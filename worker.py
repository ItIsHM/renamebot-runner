# Rename worker for @SKMalluBot, runs on InstaBox machine "renamebot".
# The serverless bot POSTs a job here; this downloads each file over MTProto
# (up to 2 GB), and re-uploads it with the new name + custom thumbnail,
# editing a progress message in the bot as it goes.
import asyncio, json, os, re, sys, time, html, traceback, shutil
from aiohttp import web, ClientSession, ClientTimeout
from pyrogram import Client, raw
from pyrogram.session import Session, Auth
from pyrogram.file_id import FileId
from pyrogram.errors import FloodWait, InternalServerError, ServiceUnavailable
from pyrogram.enums import ParseMode
from PIL import Image

RUNNER = bool(os.environ.get('RB_ONESHOT'))  # GitHub Actions one-shot run (2026-12-11)
BASE = os.environ.get('RB_BASE', '/data/home/renamebot')
CFG = os.path.join(BASE, 'config.json')
TMP = os.path.join(BASE, 'tmp')
JOBS = os.path.join(BASE, 'jobs')
os.makedirs(JOBS, exist_ok=True)
WAKE_URL = 'https://renamebot-wake.bots-5e5.workers.dev/flag'
WAKE_KEY = ''
PUBLIC_URL = ''
os.makedirs(TMP, exist_ok=True)
PARTS = 6  # parallel MTProto connections per download
CHUNK = 1024 * 1024

if RUNNER:
    os.makedirs(BASE, exist_ok=True)
    cfg = {'bot_token': os.environ['RB_BOT_TOKEN'], 'api_id': os.environ['RB_API_ID'], 'api_hash': os.environ['RB_API_HASH'],
           'job_key': '', 'channel_id': os.environ.get('RB_CHANNEL_ID') or None, 'autopost': os.environ.get('RB_AUTOPOST') == '1'}
else:
    cfg = json.load(open(CFG))
client = None
jobs = asyncio.Queue()
state = {'busy': False, 'progress': '', 'last': '', 'started': time.time(), 'batch': None, 'speed': '',
         'cpu': 0.0, 'run_start': time.time()}  # run_start resets when sysmon sees a pause/resume
MAX_RUN = 120 * 60  # InstaBox free plan max run per wake
seen = {}  # job_id -> time, drops a job the bot re-sent after a slow wake


def job_path(job):
    return os.path.join(JOBS, re.sub(r'[^0-9A-Za-z_-]', '_', str(job.get('job_id') or job['status_msg_id'])) + '.json')


def save_job(job):
    json.dump(job, open(job_path(job), 'w'))


def save_cfg():
    if not RUNNER:
        json.dump(cfg, open(CFG, 'w'))


async def get_client(fresh=False):
    # fresh=True drops the old connection + sqlite handle (a paused/restored machine can leave it locked)
    global client
    if client and client.is_connected and not fresh:
        return client
    if client:
        try:
            await client.stop()
        except Exception:
            pass
        try:
            client.storage.conn.close()
        except Exception:
            pass
        client = None
        await drop_pool()
    if not (cfg.get('bot_token') and cfg.get('api_id') and cfg.get('api_hash')):
        raise RuntimeError('worker not set up')
    client = Client('renamebot', api_id=int(cfg['api_id']), api_hash=cfg['api_hash'],
                    bot_token=cfg['bot_token'], workdir=BASE, no_updates=True,
                    max_concurrent_transmissions=PARTS + 2)
    await client.start()
    return client


pool = {}  # dc_id -> media sessions, made once per client and reused for every file
pool_lock = asyncio.Lock()


async def drop_pool():
    for ss in pool.values():
        for se in ss:
            try:
                await se.stop()
            except Exception:
                pass
    pool.clear()


async def get_pool(c, dc):
    # Each new media session on another DC costs one auth.ExportAuthorization; doing that for every
    # file got the bot a FLOOD_WAIT, so sessions are kept and reused across files and batches.
    async with pool_lock:
        ss = pool.setdefault(dc, [])
        home = await c.storage.dc_id()
        while len(ss) < PARTS:
            key = await c.storage.auth_key() if dc == home else await Auth(c, dc, await c.storage.test_mode()).create()
            se = Session(c, dc, key, await c.storage.test_mode(), is_media=True)
            await se.start()
            try:
                if dc != home:
                    ex = await c.invoke(raw.functions.auth.ExportAuthorization(dc_id=dc))
                    await se.invoke(raw.functions.auth.ImportAuthorization(id=ex.id, bytes=ex.bytes))
            except Exception:
                await se.stop()
                if not ss:
                    raise
                break  # fewer sessions is fine
            ss.append(se)
        return ss


# ---- fast upload (2026-12-24): pyrogram's save_file uses 1 media session x 4 workers and drops failed parts
# silently. Big files now go over the home-DC session pool (PARTS sessions) x UP_W parallel parts each, with retries.
UP_W = int(os.environ.get('RB_UP_W', '4'))
STATS = {'up_fw': 0, 'dl_fw': 0}
GF_SEM = asyncio.Semaphore(int(os.environ.get('RB_GF_MAX', '8')))   # GetFile requests in flight, all files together
UP_SEM = asyncio.Semaphore(int(os.environ.get('RB_UP_MAX', '8')))   # SaveBigFilePart in flight, all files together
_ORIG_SAVE = Client.save_file


async def fast_save_file(self, path, file_id=None, file_part=0, progress=None, progress_args=()):
    import math
    if not isinstance(path, str) or file_id is not None or file_part or not os.path.isfile(path) \
            or os.path.getsize(path) <= 10 * 1024 * 1024:
        return await _ORIG_SAVE(self, path, file_id, file_part, progress, progress_args)
    size = os.path.getsize(path)
    if size > 2000 * 1024 * 1024:  # bot limit; without this every part failed FILE_PARTS_INVALID with retries (2026-12-25)
        raise ValueError(f'2 GB-yil kooduthal ({human(size)}), bot-inu upload cheyyan pattilla')
    PS = 512 * 1024
    total = math.ceil(size / PS)
    fid = self.rnd_id()
    ss = await get_pool(self, await self.storage.dc_id())
    nxt, done, err = [0], [0], []
    fd = os.open(path, os.O_RDONLY)

    async def w(se):
        while not err:
            k = nxt[0]
            if k >= total:
                return
            nxt[0] += 1
            chunk = os.pread(fd, PS, k * PS)
            tr = -1
            while True:
                tr += 1
                try:
                    async with UP_SEM:
                        ok = await se.invoke(raw.functions.upload.SaveBigFilePart(
                            file_id=fid, file_part=k, file_total_parts=total, bytes=chunk), sleep_threshold=0)
                    if ok:
                        break
                    raise RuntimeError('part not saved')
                except FloodWait as fw:  # wait OUTSIDE UP_SEM so other parts keep going (2026-12-25)
                    STATS['up_fw'] += 1
                    tr -= 1
                    await asyncio.sleep(int(fw.value) + 0.2)
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if tr == 9 or getattr(e, 'CODE', None) == 400:
                        err.append(e)
                        return
                    await asyncio.sleep(2 + tr)
            done[0] += len(chunk)

    async def tick():
        while True:
            await asyncio.sleep(1)
            if progress:
                try:
                    await progress(min(done[0], size), size, *progress_args)
                except Exception:
                    pass
    tk = asyncio.create_task(tick())
    t0, fw0 = time.time(), STATS['up_fw']
    try:
        await asyncio.gather(*[w(se) for se in ss for _ in range(UP_W)])
    finally:
        tk.cancel()
        os.close(fd)
        dt = max(time.time() - t0, 0.1)
        print(f'[speed] UP {os.path.basename(path)[:50]} {size/1048576:.0f}MB {dt:.0f}s {size/1048576/dt:.1f}MB/s floodwaits={STATS["up_fw"]-fw0}', flush=True)
    if err:
        raise err[0]
    if progress:
        await progress(size, size, *progress_args)
    return raw.types.InputFileBig(id=fid, parts=total, name=os.path.basename(path))

Client.save_file = fast_save_file


TAG_RE = re.compile(r'⟦(\w+)¦([c!]*)¦([^⟧]*)⟧')
FFPROBE = os.path.join(BASE, 'bin', 'ffprobe')
LANG = {'mal': 'Malayalam', 'tam': 'Tamil', 'tel': 'Telugu', 'kan': 'Kannada', 'hin': 'Hindi', 'eng': 'English',
        'ben': 'Bengali', 'mar': 'Marathi', 'pan': 'Punjabi', 'guj': 'Gujarati', 'urd': 'Urdu', 'kor': 'Korean',
        'jpn': 'Japanese', 'chi': 'Chinese', 'zho': 'Chinese', 'cmn': 'Chinese', 'spa': 'Spanish', 'fre': 'French',
        'fra': 'French', 'ger': 'German', 'deu': 'German', 'ita': 'Italian', 'rus': 'Russian', 'ara': 'Arabic',
        'tha': 'Thai', 'ind': 'Indonesian', 'may': 'Malay', 'msa': 'Malay', 'vie': 'Vietnamese', 'tur': 'Turkish',
        'por': 'Portuguese', 'fil': 'Filipino', 'tgl': 'Tagalog', 'sin': 'Sinhala', 'nep': 'Nepali', 'ori': 'Odia'}
ACODEC = {'aac': 'AAC', 'ac3': 'DD', 'eac3': 'DDP', 'dts': 'DTS', 'truehd': 'TrueHD', 'opus': 'Opus', 'mp3': 'MP3',
          'flac': 'FLAC', 'vorbis': 'Vorbis', 'pcm_s16le': 'PCM'}
VCODEC = {'hevc': 'HEVC', 'h264': 'x264', 'av1': 'AV1', 'vp9': 'VP9', 'mpeg4': 'XviD'}


def lang_of(st):
    t = st.get('tags') or {}
    code = (t.get('language') or '').lower()
    if code in LANG:
        return LANG[code]
    title = t.get('title') or ''
    for name in set(LANG.values()):
        if name.lower() in title.lower():
            return name
    return ''


def uniq(xs):
    out = []
    for x in xs:
        if x and x not in out:
            out.append(x)
    return out


def probe_file(path):
    """duration, size, resolution, audio, audiofull, subtitle, quality read from the file (ffprobe)."""
    import subprocess
    info = {'size': human(os.path.getsize(path))}
    try:
        r = subprocess.run([FFPROBE, '-v', 'error', '-show_format', '-show_streams', '-of', 'json', path],
                           capture_output=True, timeout=60)
        j = json.loads(r.stdout or b'{}')
    except Exception:
        traceback.print_exc()
        return info
    d = float((j.get('format') or {}).get('duration') or 0)
    if d:
        t = int(d)
        info['duration'] = f'{t // 3600:02d}:{t % 3600 // 60:02d}:{t % 60:02d}'
    ss = j.get('streams') or []
    v = next((x for x in ss if x.get('codec_type') == 'video' and not (x.get('disposition') or {}).get('attached_pic')), None)
    if v and v.get('width'):
        w, h = v['width'], v['height']
        info['resolution'] = f'{w}x{h}'
        lbl = next((f'{p}p' for p, mw in ((2160, 3200), (1440, 2200), (1080, 1600), (720, 1100), (576, 900), (480, 0))
                    if w >= mw or h >= p * 0.9), '')
        bits = '10bit' if '10' in (v.get('pix_fmt') or '') else ''
        info['quality'] = ' '.join(x for x in (lbl, VCODEC.get(v.get('codec_name'), ''), bits) if x)
    au = [x for x in ss if x.get('codec_type') == 'audio']
    info['audio'] = ', '.join(uniq(lang_of(a) for a in au))
    full = []
    for a in au:
        ch = a.get('channels') or 0
        chs = {1: '1.0', 2: '2.0', 6: '5.1', 8: '7.1'}.get(ch, f'{ch}ch' if ch else '')
        full.append(' '.join(x for x in (lang_of(a), ACODEC.get(a.get('codec_name'), (a.get('codec_name') or '').upper()), chs) if x))
    info['audiofull'] = ', '.join(uniq(full))
    info['subtitle'] = ', '.join(uniq(lang_of(x) for x in ss if x.get('codec_type') == 'subtitle'))
    return info


FFMPEG = os.path.join(BASE, 'bin', 'ffmpeg')
SUB_EXT = ('.srt', '.ass', '.ssa', '.vtt')
LANG_CODE = {v.lower(): k for k, v in LANG.items()}
SE_RE = re.compile(r'(?i)S(\d{1,2})\s*[._ -]?\s*E[Pp]?(\d{1,3})|(\d{1,2})x(\d{1,3})|\b(?:E|EP|Episode)\s*[._ -]?(\d{1,3})\b')


def sub_label(st):
    # how a subtitle track is shown in the bot's numbered list (and matched again at mux time)
    t = st.get('tags') or {}
    parts = [lang_of(st) or (t.get('language') or 'und'), t.get('title') or '', (st.get('codec_name') or '').upper()]
    out = []
    for x in parts:
        if x and x.lower() not in ' '.join(out).lower():
            out.append(x)
    return ' · '.join(out)


def streams_of(path):
    import subprocess
    r = subprocess.run([FFPROBE, '-v', 'error', '-show_streams', '-of', 'json', path], capture_output=True, timeout=60)
    return (json.loads(r.stdout or b'{}').get('streams')) or []


def parse_se(name):
    m = SE_RE.search(name or '')
    if not m:
        return None, None
    if m.group(1):
        return int(m.group(1)), int(m.group(2))
    if m.group(3):
        return int(m.group(3)), int(m.group(4))
    return None, int(m.group(5))


async def load_subs(c, job):
    # downloads the subtitle the user sent for this batch; a .zip is opened and every subtitle in it kept
    import zipfile
    mid = job.get('sub_msg_id')
    if not mid:
        return []
    d = os.path.join(TMP, 'subs')
    import shutil
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    msg = await get_media_msg(c, job['chat_id'], mid)
    if not msg:
        raise RuntimeError('subtitle message kittiyilla')
    name = (msg.document.file_name if msg and msg.document else '') or 'sub.srt'
    src = await c.download_media(msg.document.file_id if getattr(msg, 'fake', False) else msg,
                                 file_name=os.path.join(d, 'src_' + re.sub(r'[\\/]', '_', name)))
    await drop_sent(c, job['chat_id'], mid)
    if not name.lower().endswith('.zip'):
        return [src]
    out = []
    with zipfile.ZipFile(src) as z:
        for k, n in enumerate(z.namelist()):
            if n.lower().endswith(SUB_EXT) and not n.startswith('__MACOSX'):
                dst = os.path.join(d, f'{k}_' + os.path.basename(n))
                open(dst, 'wb').write(z.read(n))
                out.append(dst)
    os.remove(src)
    return out


def pick_sub(subs, it, zipped):
    if not subs:
        return None
    if not zipped:
        return subs[0]  # one subtitle: same one for every file (all qualities of a movie)
    s, e = it.get('season'), it.get('episode')
    if s is None and e is None:
        s, e = parse_se(it.get('orig_name') or it['file_name'])
    if e is None:
        return subs[0] if len(subs) == 1 else None
    loose = None
    for p in subs:
        ss, ee = parse_se(os.path.basename(p).split('_', 1)[-1])
        if ee == e and (ss == s or (ss is None and s is None)):
            return p
        if ee == e and (ss is None or s is None) and loose is None:
            loose = p
    return loose


def mux(path, sub, title, drop):
    """Adds the subtitle as a selectable track (not default) and leaves out the old subtitle tracks
    whose label is in drop. Copies every stream, so it only takes as long as writing the file."""
    import subprocess
    root, ext = os.path.splitext(path)
    if ext.lower() not in ('.mkv', '.mp4', '.m4v', '.mov'):
        raise RuntimeError(f'{ext or "ee"} file-il subtitle add cheyyan pattilla (mkv/mp4 maathram)')
    mp4 = ext.lower() != '.mkv'
    subs = [x for x in streams_of(path) if x.get('codec_type') == 'subtitle']
    cmd = [FFMPEG, '-y', '-v', 'error', '-i', path]
    if sub:
        to_utf8(sub)
        cmd += ['-i', sub]
    cmd += ['-map', '0']
    keep = 0
    for k, st in enumerate(subs):
        if sub_label(st) in drop:
            cmd += ['-map', f'-0:s:{k}']
        else:
            keep += 1
    if sub:
        cmd += ['-map', '1:0']
    cmd += ['-c', 'copy']
    if mp4:
        cmd += ['-c:s', 'mov_text']
    if sub:
        lang = next((code for name, code in LANG_CODE.items() if name in title.lower()), 'und')
        # no default flag: VLC places an auto-selected text sub wrongly; picked by hand it sits centered
        cmd += ['-disposition:s', '0',
                f'-metadata:s:s:{keep}', f'title={title}', f'-metadata:s:s:{keep}', f'language={lang}']
    if mp4:
        cmd += ['-movflags', '+faststart']
    out = root + '.mux' + ext
    r = subprocess.run(cmd + [out], capture_output=True, timeout=1800)
    if r.returncode != 0 or not os.path.exists(out):
        if os.path.exists(out):
            os.remove(out)
        raise RuntimeError('subtitle add aayilla: ' + (r.stderr or b'').decode(errors='replace')[-300:])
    os.replace(out, path)


TEXT_SUBS = ('subrip', 'ass', 'ssa', 'mov_text', 'webvtt', 'text')
TR_URL = 'https://clients5.google.com/translate_a/t?client=dict-chrome-ex&sl=en&tl=ml'


def english_track(path):
    """index (among subtitle streams) of the English text subtitle to translate; non-SDH first."""
    best = None
    for k, st in enumerate(x for x in streams_of(path) if x.get('codec_type') == 'subtitle'):
        t = st.get('tags') or {}
        lang = (t.get('language') or '').lower()
        title = (t.get('title') or '').lower()
        if (st.get('codec_name') or '') not in TEXT_SUBS:
            continue
        if not (lang in ('en', 'eng') or 'english' in title):
            continue
        sdh = 'sdh' in title or 'hearing' in title or (st.get('disposition') or {}).get('hearing_impaired')
        forced = 'forced' in title or (st.get('disposition') or {}).get('forced')
        rank = (1 if forced else 0) * 2 + (1 if sdh else 0)
        if best is None or rank < best[0]:
            best = (rank, k)
    return None if best is None else best[1]


def translate_lines(lines):
    import urllib.request, urllib.parse
    out, batch, size = [], [], 0

    def send(b):
        data = urllib.parse.urlencode([('q', x) for x in b]).encode()
        for a in range(4):
            try:
                req = urllib.request.Request(TR_URL, data=data, headers={'User-Agent': 'Mozilla/5.0'})
                r = json.loads(urllib.request.urlopen(req, timeout=30).read())
                if isinstance(r, str):
                    r = [r]
                if len(r) == len(b):
                    return [x if isinstance(x, str) else (x[0] if x else '') for x in r]
            except Exception:
                traceback.print_exc()
            time.sleep(2 + a * 3)
        raise RuntimeError('Google translate reply vannilla')

    for x in lines:
        if batch and (len(batch) >= 60 or size + len(x) > 4000):
            out += send(batch)
            batch, size = [], 0
            time.sleep(0.3)
        batch.append(x)
        size += len(x)
    if batch:
        out += send(batch)
    return out


def translated_sub(path):
    """pulls the file's English text subtitle out as srt and writes a Malayalam copy; None if it has none."""
    import subprocess
    k = english_track(path)
    if k is None:
        return None
    src = path + '.en.srt'
    r = subprocess.run([FFMPEG, '-y', '-v', 'error', '-i', path, '-map', f'0:s:{k}', '-c:s', 'srt', src],
                       capture_output=True, timeout=600)
    if r.returncode != 0 or not os.path.exists(src):
        raise RuntimeError('English subtitle edukkan pattiyilla: ' + (r.stderr or b'').decode(errors='replace')[-200:])
    blocks = re.split(r'\n\s*\n', open(src, encoding='utf-8', errors='replace').read().replace('\r', '').strip())
    os.remove(src)
    cues = []
    for b in blocks:
        ls = b.split('\n')
        i = next((j for j, l in enumerate(ls) if '-->' in l), None)
        if i is None:
            continue
        text = '\n'.join(ls[i + 1:]).strip()
        if text:
            cues.append((ls[i].strip(), text))
    if not cues:
        return None
    ml = translate_lines([t for _, t in cues])
    dst = path + '.ml.srt'
    with open(dst, 'w', encoding='utf-8') as f:
        for n, ((tm, en), tr) in enumerate(zip(cues, ml), 1):
            f.write(f'{n}\n{tm}\n{(tr or en).strip()}\n\n')
    return dst


def to_utf8(p):
    b = open(p, 'rb').read()
    for enc in ('utf-8-sig', 'utf-16', 'cp1252'):
        try:
            t = b.decode(enc)
            break
        except UnicodeError:
            continue
    else:
        return
    if enc != 'utf-8-sig' or b.startswith(b'\xef\xbb\xbf'):
        open(p, 'w', encoding='utf-8').write(t)


async def probe_tracks(c, chat, mids):
    # reads only the first 2 MB of each file (enough for an mkv's track list) to list its subtitle tracks
    msgs = await c.get_messages(chat, mids)
    msgs = [m for m in (msgs if isinstance(msgs, list) else [msgs]) if m and not m.empty and m.media]
    sem = asyncio.Semaphore(PARTS)
    labels = []

    async def one(k, m):
        media = m.document or m.video
        if not media:
            return
        p = os.path.join(TMP, f'probe_{k}')
        async with sem:
            try:
                fid = FileId.decode(media.file_id)
                loc = raw.types.InputDocumentFileLocation(id=fid.media_id, access_hash=fid.access_hash,
                                                          file_reference=fid.file_reference, thumb_size='')
                se = (await get_pool(c, fid.dc_id))[k % PARTS]
                with open(p, 'wb') as f:
                    for off in (0, CHUNK):
                        r = await se.invoke(raw.functions.upload.GetFile(location=loc, offset=off, limit=CHUNK))
                        f.write(r.bytes)
                        if len(r.bytes) < CHUNK:
                            break
                for st in await asyncio.get_running_loop().run_in_executor(None, streams_of, p):
                    if st.get('codec_type') == 'subtitle':
                        labels.append(sub_label(st))
            except Exception:
                traceback.print_exc()
            finally:
                if os.path.exists(p):
                    os.remove(p)

    await asyncio.gather(*(one(k, m) for k, m in enumerate(msgs)))
    return uniq(labels)


async def fill_tags(caption, path):
    # the bot leaves ⟦key¦flags¦fallback⟧ for tags that come from the downloaded file itself
    if not caption or '⟦' not in caption:
        return caption
    info = await asyncio.get_running_loop().run_in_executor(None, probe_file, path)

    def val(m):
        k, fl, fb = m.group(1), m.group(2), m.group(3)
        got = html.escape(info.get(k) or '')
        return (fb or got) if 'c' in fl else (got or fb)

    out = []
    for line in caption.split('\n'):
        ms = list(TAG_RE.finditer(line))
        if not ms:
            out.append(line); continue
        if any('!' in m.group(2) for m in ms) and not any(val(m) for m in ms):
            tags = ''.join(re.findall(r'<[^>]+>', line))
            if out: out[-1] += tags
            elif tags: out.append(tags)
            continue
        out.append(TAG_RE.sub(val, line))
    return '\n'.join(out).strip('\n')


def human(n):
    for u in ('B', 'KB', 'MB', 'GB'):
        if n < 1024 or u == 'GB':
            return f'{n:.1f} {u}' if u != 'B' else f'{int(n)} B'
        n /= 1024


def hms(s):
    s = int(s)
    if s >= 3600:
        return f'{s // 3600}h {s % 3600 // 60:02d}m {s % 60:02d}s'
    return f'{s // 60}m {s % 60:02d}s' if s >= 60 else f'{s}s'


def sysline():
    try:
        return f'🖥 CPU {round(state["cpu"])}% · RAM {human(mem()[0])} / {human(mem()[1])}'
    except Exception:
        return ''


VCODEC = {'h264': 'H.264', 'hevc': 'HEVC', 'av1': 'AV1', 'vp9': 'VP9', 'mpeg4': 'MPEG-4', 'mpeg2video': 'MPEG-2'}


def src_info(path):
    """(text, dims) about a downloaded video: resolution, codec, bit depth, fps, duration, tracks, size, bitrate."""
    try:
        import subprocess
        r = subprocess.run([FFPROBE, '-v', 'error', '-show_streams', '-show_format', '-of', 'json', path],
                           capture_output=True, timeout=60)
        j = json.loads(r.stdout or b'{}')
        ss, fm = j.get('streams') or [], j.get('format') or {}
        v = next((x for x in ss if x.get('codec_type') == 'video' and not (x.get('disposition') or {}).get('attached_pic')), None)
        na = sum(1 for x in ss if x.get('codec_type') == 'audio')
        ns = sum(1 for x in ss if x.get('codec_type') == 'subtitle')
        dur = float(fm.get('duration') or 0)
        size = os.path.getsize(path)
        kb = int(fm.get('bit_rate') or 0) // 1000 or (int(size * 8 / dur / 1000) if dur else 0)
        line1 = ''
        dims = {}
        if v:
            w, h = int(v.get('width') or 0), int(v.get('height') or 0)
            dims = {'w': w, 'h': h}
            try:
                n_, d_ = (v.get('avg_frame_rate') or v.get('r_frame_rate') or '0/1').split('/')
                fps = float(n_) / float(d_ or 1)
            except Exception:
                fps = 0
            bit = ' 10bit' if '10' in (v.get('pix_fmt') or '') else ''
            line1 = f'🎞 {w}x{h} · {VCODEC.get(v.get("codec_name"), (v.get("codec_name") or "?").upper())}{bit}' + \
                    (f' · {fps:.3f}'.rstrip('0').rstrip('.') + ' fps' if fps else '') + (f' · ⏱ {hms(dur)}' if dur else '')
        line2 = f'🔊 {na} audio · 💬 {ns} sub · 📦 {human(size)}' + (f' · {kb:,} kbps' if kb else '')
        return '\n'.join(x for x in (line1, line2) if x), dims
    except Exception:
        traceback.print_exc()
        return '', {}


def out_dims(dims, res):
    w, h = dims.get('w') or 0, dims.get('h') or 0
    if not w or not h:
        return ''
    ow = min(CONV_W[res], w)
    oh = int(round(h * ow / w / 2) * 2)
    return f'{ow}x{oh}'


def shrink_render(c, chat, mid, head, big, small, phase):
    """live progress for shrink_video: head (list of lines), source size, output path, phase line (list, mutable)."""
    last = [0.0]

    async def sprog(cur, dur, speed, el):
        now = time.time()
        if now - last[0] < 5:
            return
        last[0] = now
        pct = min(cur * 100 / dur, 100) if dur else 0
        rate = cur / el if el > 0 else 0
        eta = (dur - cur) / rate if rate else 0
        sz = os.path.getsize(small) if os.path.exists(small) else 0
        est = f' (~{human(sz * dur / cur)} aavum)' if cur > 30 and dur else ''
        state['speed'] = f'⚙️ {speed}'
        text = '\n'.join([*head, '', f'⚠️ {human(big)} aayi (2 GB-il kooduthal)', phase[0],
                          f'{pbar(pct)} {pct:.1f}%', f'⏱ {hms(cur)} / {hms(dur)} · ⚡ {speed or "?"}',
                          f'⌛ {hms(el)} kazhinju · ⏳ {hms(eta)} baaki', f'💾 Output: {human(sz)}{est}', sysline()])
        state['progress'] = text
        await edit(c, chat, mid, text)
    return sprog


def pbar(pct, n=20):
    """braille progress bar: 20 cells with 7 in-between levels, so it moves about every 1%."""
    x = max(0.0, min(pct, 100.0)) * n / 100
    full = int(x)
    mid = '⣀⣄⣤⣦⣶⣷⣿'[int((x - full) * 7)] if full < n else ''
    return '⣿' * full + mid + '⣀' * (n - full - len(mid))


view = {'main': '', 'next': '', 'last': 0}  # one status message: current file + next file prefetch


class Progress:
    # muted=True: this is the next file downloading in the background; it shows under the current one
    def __init__(self, c, chat, mid, head, phase):
        self.c, self.chat, self.mid, self.head, self.phase = c, chat, mid, head, phase
        self.t0 = time.time(); self.muted = False

    async def __call__(self, cur, total):
        now = time.time()
        pct = cur * 100 / total if total else 0
        speed = cur / max(now - self.t0, 0.1)
        eta = (total - cur) / speed if speed else 0
        filled = int(pct // 10)
        bar = f'{pbar(pct)} {pct:.1f}%'
        if self.muted:
            view['next'] = (f'⏭ Next: {self.head}\n📥 {bar}\n{human(cur)} / {human(total)} · ⚡ {human(speed)}/s'
                            if cur < total else f'⏭ Next: {self.head}\n✅ Download ready')
        else:
            state['speed'] = f'{self.phase.split()[0]} {human(speed)}/s'
            view['main'] = (f'📁 {self.head}\n\n{self.phase}\n{bar}\n'
                            f'{human(cur)} / {human(total)}\n⚡ {human(speed)}/s · ⌛ {hms(now - self.t0)} · ⏳ {hms(eta)} baaki\n{sysline()}')
        if now - view['last'] < 4 and cur < total:
            return
        view['last'] = now
        text = view['main'] + (f'\n\n━━━━━━━━━━\n{view["next"]}' if view['next'] and view['main'] else '')
        state['progress'] = text
        await edit(self.c, self.chat, self.mid, text)


def as_fn(p):
    async def f(cur, total):
        await p(cur, total)
    return f


async def fast_download(c, msg, path, prog):
    """Download in PARTS byte ranges at once, each over its own MTProto connection."""
    media = msg.document or msg.video or msg.audio or msg.animation
    size = getattr(media, 'file_size', 0) or 0
    if size < 20 * CHUNK:
        return await c.download_media(msg, file_name=path, progress=as_fn(prog))
    n = -(-size // CHUNK)
    per = -(-n // PARTS)
    done = [0]
    fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, size)

        fid = FileId.decode(media.file_id)
        loc = raw.types.InputDocumentFileLocation(id=fid.media_id, access_hash=fid.access_hash,
                                                  file_reference=fid.file_reference, thumb_size='')
        ss = await get_pool(c, fid.dc_id)
        per = -(-n // len(ss))

        async def part(se, start):
            cnt = min(per, n - start)
            for k in range(start, start + cnt):
                # Telegram sometimes answers -503 Timeout / -500 on one chunk: retry that chunk (2026-12-19)
                tr_ = -1
                while True:
                    tr_ += 1
                    try:
                        async with GF_SEM:  # cap across ALL files: 3 parallel files x 6 parts hit FLOOD_WAIT nonstop (2026-12-25)
                            r = await se.invoke(raw.functions.upload.GetFile(location=loc, offset=k * CHUNK, limit=CHUNK),
                                                sleep_threshold=0)
                        break
                    except FloodWait as fw_:  # wait outside GF_SEM (2026-12-25)
                        STATS['dl_fw'] += 1
                        tr_ -= 1  # flood wait is not a failure
                        await asyncio.sleep(int(fw_.value) + 0.2)
                        continue
                    except (ServiceUnavailable, InternalServerError, asyncio.TimeoutError, OSError) as e_:
                        if tr_ == 9:
                            raise
                        print('GetFile retry', k, tr_, e_)
                        await asyncio.sleep(min(2 + tr_ * 3, 20))
                if not isinstance(r, raw.types.upload.File):
                    raise RuntimeError('CDN redirect, not supported')
                os.pwrite(fd, r.bytes, k * CHUNK)
                done[0] += len(r.bytes)
                await prog(done[0], size)
                if len(r.bytes) < CHUNK and k * CHUNK + len(r.bytes) < size:
                    raise RuntimeError('download part incomplete')

        tasks = [asyncio.create_task(part(se, k * per)) for k, se in enumerate(ss) if k * per < n]
        t0_, fw0_ = time.time(), STATS['dl_fw']
        try:
            await asyncio.gather(*tasks)
            dt_ = max(time.time() - t0_, 0.1)
            print(f'[speed] DL {os.path.basename(path)[:50]} {size/1048576:.0f}MB {dt_:.0f}s {size/1048576/dt_:.1f}MB/s floodwaits={STATS["dl_fw"]-fw0_}', flush=True)
        except Exception:
            for t in tasks:
                t.cancel()
            raise
    except Exception:
        os.close(fd)
        if os.path.exists(path):
            os.remove(path)
        raise
    os.close(fd)
    await prog(size, size)
    return path


# ---- auto-delete (2026-12-18): a file the owner sent is deleted from the chat once it is downloaded.
# Its file_id is kept in fids.json first, so a retry / resumed job can still download it after the delete.
FIDS = os.path.join(BASE, 'fids.json')


def _fids():
    try:
        return json.load(open(FIDS))
    except Exception:
        return {}


def remember_media(chat, mid, msg):
    media = msg.document or msg.video or msg.audio or msg.animation
    if not media:
        return
    d = _fids()
    d[f'{chat}:{mid}'] = {'file_id': media.file_id, 'size': getattr(media, 'file_size', 0) or 0,
                          'name': getattr(media, 'file_name', '') or '', 'at': int(time.time())}
    cut = time.time() - 7 * 86400
    d = {k: v for k, v in d.items() if v.get('at', 0) > cut}
    try:
        json.dump(d, open(FIDS, 'w'))
    except Exception:
        traceback.print_exc()


def remembered(chat, mid):
    """stand-in message for a deleted one: .document with file_id / file_size / file_name."""
    v = _fids().get(f'{chat}:{mid}')
    if not v:
        return None
    from types import SimpleNamespace as NS
    doc = NS(file_id=v['file_id'], file_size=v.get('size') or 0, file_name=v.get('name') or '')
    return NS(document=doc, video=None, audio=None, animation=None, media=True, empty=False, fake=True)


async def get_media_msg(c, chat, mid):
    msg = None
    try:
        msg = await c.get_messages(chat, mid)
    except Exception:
        traceback.print_exc()
    if msg and not msg.empty and msg.media:
        remember_media(chat, mid, msg)
        return msg
    return remembered(chat, mid)


async def drop_sent(c, chat, mid):
    """delete the owner's own file message (private chat only) after it was downloaded."""
    if not mid or not chat or int(chat) < 0:
        return
    try:
        await c.delete_messages(chat, int(mid))
    except Exception:
        traceback.print_exc()


BOT_MAX = 2000 * 1024 * 1024  # bot upload limit


async def fetch(c, chat, it, path, prog, max_size=None):
    msg = await get_media_msg(c, chat, it['message_id'])
    if not msg:
        raise RuntimeError('original message kittiyilla (delete aayo?)')
    media = msg.document or msg.video or msg.audio or msg.animation
    sz = getattr(media, 'file_size', 0) or 0
    if max_size and sz > max_size:  # rename batch: >2 GB can't go back up, so don't even download (2026-12-25)
        raise ValueError(f'2 GB-yil kooduthal ({human(sz)}), skip cheythu. Original msg delete cheythilla.')
    if getattr(msg, 'fake', False) and (msg.document.file_size or 0) < 20 * CHUNK:
        out = await c.download_media(msg.document.file_id, file_name=path, progress=as_fn(prog))
    else:
        out = await fast_download(c, msg, path, prog)
    await drop_sent(c, chat, it['message_id'])
    return out


live_mids = set()   # status messages of running/queued jobs: they carry a ❌ Cancel button
cancelled = set()   # status msg ids the user cancelled (queued ones are skipped in job_loop)
current = {'mid': None, 'task': None}


def cancel_kb(mid):
    from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton
    return InlineKeyboardMarkup([[InlineKeyboardButton('❌ Cancel', callback_data=f'jx:{mid}')]])


async def edit(c, chat, mid, text):
    try:
        if mid in live_mids:
            await c.edit_message_text(chat, mid, text, parse_mode=ParseMode.DISABLED, reply_markup=cancel_kb(mid))
        else:
            await c.edit_message_text(chat, mid, text, parse_mode=ParseMode.DISABLED)
    except Exception:
        pass


def kill_children():
    """stop ffmpeg/ffprobe started by this worker (a cancelled task does not stop its subprocess)."""
    import subprocess
    subprocess.run(['pkill', '-KILL', '-P', str(os.getpid()), '-f', 'bin/ff'], capture_output=True)


async def sysmon():
    # CPU % from /proc/stat; a big wall-clock jump between ticks means the machine was paused,
    # so the max-run clock starts again
    prev, last = None, time.time()
    while True:
        await asyncio.sleep(5)
        now = time.time()
        if now - last > 60:
            state['run_start'] = now
        last = now
        try:
            v = [int(x) for x in open('/proc/stat').readline().split()[1:]]
            idle, tot = v[3] + v[4], sum(v)
            if prev:
                dt = tot - prev[1]
                state['cpu'] = 100.0 * (1 - (idle - prev[0]) / dt) if dt else 0.0
            prev = (idle, tot)
        except Exception:
            pass


def mem():
    m = {}
    for line in open('/proc/meminfo'):
        k, v = line.split(':')
        m[k] = int(v.split()[0]) * 1024
    return m['MemTotal'] - m['MemAvailable'], m['MemTotal']


async def keep_awake():
    # A request to the machine's own public port counts as use on InstaBox,
    # so the machine doesn't idle-pause in the middle of a long upload.
    async with ClientSession(timeout=ClientTimeout(total=20)) as s:
        while True:
            await asyncio.sleep(60)
            if state['busy'] or not jobs.empty():
                try:
                    await s.get(PUBLIC_URL + '/health')
                except Exception:
                    pass


async def make_thumb(c, file_id):
    if not file_id:
        return None
    raw = os.path.join(TMP, 'thumb_raw')
    api = f"https://api.telegram.org/bot{cfg['bot_token']}"
    err = None
    for _ in range(3):
        try:
            async with ClientSession(timeout=ClientTimeout(total=60)) as s:
                async with s.get(api + '/getFile', params={'file_id': file_id}) as r:
                    j = await r.json()
                if not j.get('ok'):
                    raise RuntimeError(j.get('description', 'getFile failed'))
                url = f"https://api.telegram.org/file/bot{cfg['bot_token']}/{j['result']['file_path']}"
                async with s.get(url) as r:
                    r.raise_for_status()
                    open(raw, 'wb').write(await r.read())
            break
        except Exception as e:
            err = e
            await asyncio.sleep(3)
    else:
        raise RuntimeError(str(err))
    out = os.path.join(TMP, 'thumb.jpg')
    im = Image.open(raw).convert('RGB')
    im.thumbnail((320, 320))
    im.save(out, 'JPEG', quality=85)
    os.remove(raw)
    return out


async def run_job(job):
    c = await get_client(fresh=True)
    chat, mid = job['chat_id'], job['status_msg_id']
    items = job['items']
    total = len(items)
    await edit(c, chat, mid, f'✅ Server online. {total} file{"s" if total != 1 else ""} start cheyyunnu…')
    try:  # pin the progress message while the batch runs
        if job.get('pin') is False:
            raise StopIteration
        svc = await c.pin_chat_message(chat, mid, disable_notification=True, both_sides=True)
        if svc:  # drop the "pinned a message" service line
            await c.delete_messages(chat, svc.id)
    except StopIteration:
        pass
    except Exception:
        traceback.print_exc()
    thumb = None
    try:
        thumb = await make_thumb(c, job.get('thumb_file_id'))
    except Exception as e:
        await c.send_message(chat, f'⚠️ Thumbnail edukkan pattiyilla, thumbnail illathe ayakkunnu.\n{e}')
    done, failed = job.get('n_done', 0), job.get('n_failed', 0)
    subs, muxed = [], set()
    want_sub = bool(job.get('sub_msg_id'))
    drop = set(job.get('drop_subs') or [])
    tr = bool(job.get('translate'))
    if want_sub:
        try:
            subs = await load_subs(c, job)
            if not subs:
                await c.send_message(chat, '⚠️ Subtitle file-il .srt/.ass onnum kittiyilla, subtitle illathe ayakkunnu.')
        except Exception as e:
            traceback.print_exc()
            await c.send_message(chat, f'⚠️ Subtitle edukkan pattiyilla, subtitle illathe ayakkunnu.\n{e}', parse_mode=ParseMode.DISABLED)
    zipped = len(subs) > 1 or bool(subs and '.zip' in str(job.get('sub_name', '')).lower())

    def tmp_path(i):
        return os.path.join(TMP, f'f{i}_' + re.sub(r'[\\/]', '_', items[i - 1]['file_name']))

    view.update(main='', next='', last=0)
    state['batch'] = {'total': total, 'i': 0, 'done': done, 'failed': failed, 't0': time.time(), 'n0': job.get('next', 0)}
    pre = {}  # i -> (task, Progress): next file downloading while this one uploads
    for i, it in enumerate(items, 1):
        if i <= job.get('next', 0):
            continue
        name = it['file_name']
        head = f'{i}/{total}: {name}'
        state['batch']['i'] = i
        path = tmp_path(i)
        try:
            attempt = 0
            while True:  # a max-run pause can break a transfer mid-way; flood waits are waited out
                try:
                    if i in pre:
                        task, pp = pre.pop(i)
                        pp.muted = False
                        view['next'] = ''
                        try:
                            await task
                        except Exception:
                            traceback.print_exc()
                            if os.path.exists(path):
                                os.remove(path)
                    if not os.path.exists(path):
                        muxed.discard(i)
                        await fetch(c, chat, it, path, Progress(c, chat, mid, head, '📥 Downloading'), BOT_MAX)
                    if i < total and (i + 1) not in pre:
                        pp = Progress(c, chat, mid, f'{i + 1}/{total}: {items[i]["file_name"]}', '📥 Downloading')
                        pp.muted = True
                        pre[i + 1] = (asyncio.create_task(fetch(c, chat, items[i], tmp_path(i + 1), pp, BOT_MAX)), pp)
                    if i not in muxed and (subs or drop or tr):
                        sp = pick_sub(subs, it, zipped)
                        if tr:
                            await edit(c, chat, mid, f'📁 {head}\n\n🌐 English subtitle Malayalam aakkunnu…')
                            try:
                                sp = await asyncio.get_running_loop().run_in_executor(None, translated_sub, path)
                                if not sp:
                                    await c.send_message(chat, f'⚠️ {name}: English text subtitle illa, translate cheythilla.', parse_mode=ParseMode.DISABLED)
                            except Exception as e:
                                traceback.print_exc()
                                sp = None
                                await c.send_message(chat, f'⚠️ {name}: translate aayilla.\n{e}', parse_mode=ParseMode.DISABLED)
                        if subs and not sp:
                            await c.send_message(chat, f'⚠️ {name}: subtitle match aayilla, ithil add cheythilla.', parse_mode=ParseMode.DISABLED)
                        if sp or drop:
                            await edit(c, chat, mid, f'📁 {head}\n\n🎞 Subtitle add cheyyunnu…' if sp else f'📁 {head}\n\n🎞 Pazhaya subtitle kalayunnu…')
                            await asyncio.get_running_loop().run_in_executor(None, mux, path, sp, job.get('sub_title') or 'Malayalam', drop)
                        if tr and sp and os.path.exists(sp):
                            os.remove(sp)
                        muxed.add(i)
                    cap = await fill_tags(it.get('caption'), path)
                    sent = await c.send_document(chat, path, thumb=thumb, file_name=name, caption=cap or None,
                                                 parse_mode=ParseMode.HTML, force_document=True,
                                                 progress=as_fn(Progress(c, chat, mid, head, '📤 Uploading')))
                    await autopost(c, sent)
                    break
                except FloodWait as fw:
                    for t, _ in pre.values():
                        t.cancel()
                    pre.clear()
                    view['next'] = ''
                    wait = int(fw.value) + 5
                    await edit(c, chat, mid, f'📁 {head}\n\n⏳ Telegram flood wait: {hms(wait)} kazhinj thaane continue aakum…')
                    await asyncio.sleep(wait)
                except Exception:
                    attempt += 1
                    if attempt == 3 or isinstance(sys.exc_info()[1], ValueError):
                        raise
                    traceback.print_exc()
                    for t, _ in pre.values():
                        t.cancel()
                    pre.clear()
                    view['next'] = ''
                    await asyncio.sleep(10)
                    c = await get_client(fresh=True)
            done += 1
        except Exception as e:
            failed += 1
            traceback.print_exc()
            try:
                await c.send_message(chat, f'⚠️ Fail aayi: {name}\n{e}', parse_mode=ParseMode.DISABLED)
            except Exception:
                pass
        finally:
            if os.path.exists(path):
                os.remove(path)
            job['next'], job['n_done'], job['n_failed'] = i, done, failed
            state['batch'].update(done=done, failed=failed, finished=i)
            save_job(job)
    for t, _ in pre.values():
        t.cancel()
    import shutil
    shutil.rmtree(os.path.join(TMP, 'subs'), ignore_errors=True)
    if thumb and os.path.exists(thumb):
        os.remove(thumb)
    state['last'] = f'✅ {done} done' + (f', {failed} fail' if failed else '') + time.strftime(' · %H:%M IST', time.gmtime(time.time() + 19800))
    await edit(c, chat, mid, f'✅ {done} file{"s" if done != 1 else ""} rename aakki ayachu' +
               (f', {failed} fail aayi.' if failed else '.'))
    try:
        if job.get('pin') is not False:
            await c.unpin_chat_message(chat, mid)
    except Exception:
        traceback.print_exc()


# ---- parallel batch (2026-12-25, GitHub runner): one run for the whole batch, PAR_DL downloads and PAR_UP
# uploads at the same time, the rest wait in queue. One status message lists every active file.
# 3 downloads at once made Telegram throttle GetFile (3489 flood waits, 4.6 MB/s each); 1 at a time ran ~fast with
# only 74 waits (run 51697923005). So: download one by one at full speed, upload up to 3 alongside. (2026-12-25)
PAR_DL = int(os.environ.get('RB_PAR_DL', '1'))
PAR_UP = int(os.environ.get('RB_PAR_UP', '3'))


class SlotProg:
    def __init__(self, slots, key, phase):
        self.slots, self.key, self.phase, self.t0 = slots, key, phase, time.time()
        self.muted = True

    async def __call__(self, cur, total):
        self.slots[self.key] = (self.phase, cur, total, cur / max(time.time() - self.t0, 0.1))


async def run_job_par(job):
    global UP_W
    UP_W = 2  # 3 uploads x 6 sessions x 2 parts in flight
    c = await get_client(fresh=True)
    chat, mid = job['chat_id'], job['status_msg_id']
    items = job['items']
    total = len(items)
    t0 = time.time()
    await edit(c, chat, mid, f'✅ Runner online. {total} files · {PAR_DL} download + {PAR_UP} upload orumich…')
    thumb = None
    try:
        thumb = await make_thumb(c, job.get('thumb_file_id'))
    except Exception as e:
        await c.send_message(chat, f'⚠️ Thumbnail edukkan pattiyilla, thumbnail illathe ayakkunnu.\n{e}')
    subs = []
    drop = set(job.get('drop_subs') or [])
    tr = bool(job.get('translate'))
    if job.get('sub_msg_id'):
        try:
            subs = await load_subs(c, job)
            if not subs:
                await c.send_message(chat, '⚠️ Subtitle file-il .srt/.ass onnum kittiyilla, subtitle illathe ayakkunnu.')
        except Exception as e:
            await c.send_message(chat, f'⚠️ Subtitle edukkan pattiyilla, subtitle illathe ayakkunnu.\n{e}', parse_mode=ParseMode.DISABLED)
    zipped = len(subs) > 1 or bool(subs and '.zip' in str(job.get('sub_name', '')).lower())
    dl_sem, up_sem = asyncio.Semaphore(PAR_DL), asyncio.Semaphore(PAR_UP)
    room = asyncio.Semaphore(PAR_DL + PAR_UP)  # files on disk at once (runner disk is small)
    slots, res = {}, {'done': job.get('n_done', 0), 'failed': job.get('n_failed', 0), 'fin': 0}
    skip = set(job.get('done_idx') or [])
    state['batch'] = {'total': total, 'i': 0, 'done': res['done'], 'failed': res['failed'], 't0': t0, 'n0': 0}

    async def one(i, it):
        name = it['file_name']
        path = os.path.join(TMP, f'f{i}_' + re.sub(r'[\\/]', '_', name))
        key = f'{i}/{total}: {name}'
        try:
            async with room:
                for att in range(3):
                    try:
                        if not os.path.exists(path):
                            slots[key] = ('⏳ Download wait', 0, 0, 0)
                            async with dl_sem:
                                await fetch(c, chat, it, path, SlotProg(slots, key, '📥'), BOT_MAX)
                            if subs or drop or tr:
                                slots[key] = ('🎞 Subtitle', 0, 0, 0)
                                sp = pick_sub(subs, it, zipped)
                                if tr:
                                    sp = await asyncio.get_running_loop().run_in_executor(None, translated_sub, path)
                                if sp or drop:
                                    await asyncio.get_running_loop().run_in_executor(None, mux, path, sp, job.get('sub_title') or 'Malayalam', drop)
                        slots[key] = ('⏳ Upload wait', 0, 0, 0)
                        async with up_sem:
                            cap = await fill_tags(it.get('caption'), path)
                            sent = await c.send_document(chat, path, thumb=thumb, file_name=name, caption=cap or None,
                                                         parse_mode=ParseMode.HTML, force_document=True,
                                                         progress=as_fn(SlotProg(slots, key, '📤')))
                        await autopost(c, sent)
                        break
                    except FloodWait as fw:
                        slots[key] = (f'⏳ Flood wait {int(fw.value)}s', 0, 0, 0)
                        await asyncio.sleep(int(fw.value) + 5)
                    except Exception as e:
                        traceback.print_exc()
                        if att == 2 or isinstance(e, ValueError):
                            raise
                        await asyncio.sleep(10)
            res['done'] += 1
            job.setdefault('done_idx', []).append(i)
        except Exception as e:
            res['failed'] += 1
            job.setdefault('done_idx', []).append(i)
            try:
                await c.send_message(chat, f'⚠️ Fail aayi: {name}\n{e}', parse_mode=ParseMode.DISABLED)
            except Exception:
                pass
        finally:
            slots.pop(key, None)
            res['fin'] += 1
            if os.path.exists(path):
                os.remove(path)
            job['n_done'], job['n_failed'] = res['done'], res['failed']
            state['batch'].update(done=res['done'], failed=res['failed'], finished=res['fin'])
            save_job(job)

    async def ticker():
        while True:
            await asyncio.sleep(4)
            lines = [f'📦 {res["fin"]}/{total} kazhinju · ✅ {res["done"]}' + (f' · ❌ {res["failed"]}' if res['failed'] else '')
                     + f' · ⌛ {hms(time.time() - t0)}', '']
            dl = up = 0
            for k, (ph, cur, tot, sp) in list(slots.items()):
                if tot:
                    pct = cur * 100 / tot
                    lines.append(f'{ph} {k}\n{pbar(pct, 12)} {pct:.0f}% · {human(cur)}/{human(tot)} · ⚡ {human(sp)}/s')
                    if ph == '📥':
                        dl += sp
                    elif ph == '📤':
                        up += sp
                else:
                    lines.append(f'{ph} · {k}')
            waiting = total - res['fin'] - len(slots)
            if waiting > 0:
                lines.append(f'\n🕒 Queue-il {waiting} files')
            lines.append(f'\n📥 {human(dl)}/s · 📤 {human(up)}/s\n{sysline()}')
            state['speed'] = f'📥 {human(dl)}/s 📤 {human(up)}/s'
            text = '\n'.join(lines)
            state['progress'] = text
            await edit(c, chat, mid, text[:4000])

    tk = asyncio.create_task(ticker())
    try:
        await asyncio.gather(*[one(i, it) for i, it in enumerate(items, 1) if i not in skip])
    finally:
        tk.cancel()
    shutil.rmtree(os.path.join(TMP, 'subs'), ignore_errors=True)
    if thumb and os.path.exists(thumb):
        os.remove(thumb)
    d, f = res['done'], res['failed']
    await edit(c, chat, mid, f'✅ {d} file{"s" if d != 1 else ""} rename aakki ayachu' + (f', {f} fail aayi' if f else '')
               + f'.\n⌛ {hms(time.time() - t0)}')


async def set_flag(active):
    if RUNNER:
        return
    # tells the Cloudflare cron to wake this machine after a max-run pause while work is pending
    for _ in range(3):
        try:
            async with ClientSession(timeout=ClientTimeout(total=15)) as s:
                async with s.post(WAKE_URL, json={'active': active}, headers={'X-Key': WAKE_KEY}) as r:
                    if r.status == 200:
                        return
        except Exception:
            pass
        await asyncio.sleep(2)


async def job_loop():
    while True:
        job = await jobs.get()
        mid = job.get('status_msg_id')
        if mid in cancelled:
            cancelled.discard(mid)
            live_mids.discard(mid)
            try:
                os.remove(job_path(job))
            except OSError:
                pass
            continue
        state['busy'] = True
        await set_flag(True)
        live_mids.add(mid)
        try:
            kind = job.get('kind')
            task = asyncio.create_task(run_convert(job) if kind == 'convert' else run_tool(job) if kind == 'tool' else run_job_par(job) if RUNNER and len(job.get('items') or []) > 1 else run_job(job))
            current.update(mid=mid, task=task)
            try:
                await task
            except asyncio.CancelledError:
                if not task.cancelled():
                    raise
                kill_children()
                for t in asyncio.all_tasks():  # background prefetch downloads of a batch
                    if getattr(t.get_coro(), '__name__', '') == 'fetch':
                        t.cancel()
                live_mids.discard(mid)
                c = await get_client()
                await edit(c, job['chat_id'], mid, '❌ Task cancel cheythu.')
                try:
                    await c.unpin_chat_message(job['chat_id'], mid)
                except Exception:
                    pass
                shutil.rmtree(TMP, ignore_errors=True)
                os.makedirs(TMP, exist_ok=True)
        except Exception as e:
            traceback.print_exc()
            try:
                c = await get_client()
                await c.send_message(job['chat_id'], f'⚠️ Worker error: {e}', parse_mode=ParseMode.DISABLED)
            except Exception:
                pass
        finally:
            current.update(mid=None, task=None)
            if mid in live_mids:
                live_mids.discard(mid)
                try:  # job ended: drop the Cancel button from its last message
                    c = await get_client()
                    await c.edit_message_reply_markup(job['chat_id'], mid, None)
                except Exception:
                    pass
            state['busy'] = False
            state['progress'] = ''
            state['batch'] = None
            state['speed'] = ''
            try:
                os.remove(job_path(job))
            except OSError:
                pass
            if jobs.empty():
                await set_flag(False)


def authed(req):
    return req.headers.get('X-Key') == cfg['job_key']


async def health(req):
    return web.json_response({'ok': True, 'busy': state['busy'], 'queued': jobs.qsize(),
                              'setup': bool(cfg.get('bot_token') and cfg.get('api_hash'))})


async def status(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    import shutil
    du = shutil.disk_usage('/data')
    b = state['batch']
    batch = None
    if b:
        n = b.get('finished', b['n0']) - b['n0']
        left = b['total'] - b.get('finished', b['n0'])
        el = time.time() - b['t0']
        batch = {'total': b['total'], 'i': b['i'], 'done': b['done'], 'failed': b['failed'],
                 'elapsed': int(el), 'eta': int(el / n * left) if n else None}
    used, mtot = mem()
    return web.json_response({'busy': state['busy'], 'queued': jobs.qsize(), 'progress': state['progress'],
                              'batch': batch, 'speed': state['speed'], 'cpu': round(state['cpu']),
                              'ram_used': human(used), 'ram_total': human(mtot),
                              'run_left': int(MAX_RUN - (time.time() - state['run_start'])),
                              'last': state['last'], 'uptime': int(time.time() - state['started']),
                              'disk_free': human(du.free), 'disk_total': human(du.total),
                              'connected': bool(client and client.is_connected)})


async def setup(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    tok = req.headers.get('X-Bot-Token')
    api = req.headers.get('X-Tg-Api')
    if tok:
        cfg['bot_token'] = tok.strip()
    if api:
        m_id = re.search(r'\b(\d{4,10})\b', api)
        m_hash = re.search(r'\b([0-9a-f]{32})\b', api, re.I)
        if not (m_id and m_hash):
            return web.json_response({'error': 'api id/hash not found in value'}, status=400)
        cfg['api_id'], cfg['api_hash'] = m_id.group(1), m_hash.group(1)
    save_cfg()
    global client
    if client:
        try:
            await client.stop()
        except Exception:
            pass
        client = None
    try:
        c = await get_client()
        me = await c.get_me()
        return web.json_response({'ok': True, 'bot': me.username})
    except Exception as e:
        return web.json_response({'ok': False, 'error': str(e)}, status=500)


async def job(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    body = await req.json()
    jid = body.get('job_id')
    now = time.time()
    for k in [k for k, t in seen.items() if now - t > 3600]:
        del seen[k]
    if jid and jid in seen:
        return web.json_response({'ok': True, 'duplicate': True}, status=202)
    if jid:
        seen[jid] = now
    ahead = jobs.qsize() + (1 if state['busy'] else 0)
    save_job(body)
    live_mids.add(body.get('status_msg_id'))
    await jobs.put(body)
    if ahead:
        try:
            c = await get_client()
            await edit(c, body['chat_id'], body['status_msg_id'], f'✅ Server online. ⏳ Queue-il {ahead} job munpil und, wait cheyy…')
        except Exception:
            pass
    return web.json_response({'ok': True, 'ahead': ahead}, status=202)


async def cancel_route(req):
    """front: user confirmed ❌ Cancel on a status message → stop that job (running or queued)."""
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    b = await req.json()
    mid = int(b.get('mid') or 0)
    if current['mid'] == mid and current['task'] and not current['task'].done():
        current['task'].cancel()
        kill_children()
        return web.json_response({'ok': True, 'was': 'running'})
    if mid in live_mids:
        cancelled.add(mid)
        live_mids.discard(mid)
        try:
            c = await get_client()
            await c.edit_message_text(int(b.get('chat_id')), mid, '❌ Queue-il ninnu cancel cheythu.')
        except Exception:
            pass
        return web.json_response({'ok': True, 'was': 'queued'})
    return web.json_response({'ok': False, 'error': 'ee task ippo odunnilla'})



async def clearq_route(req):
    """front /cq (2026-12-25): drop every queued job (the running one keeps going)."""
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    b = await req.json()
    n = 0
    for mid in list(live_mids):
        if mid == current['mid']:
            continue
        cancelled.add(mid)
        live_mids.discard(mid)
        n += 1
        try:
            c = await get_client()
            await c.edit_message_text(int(b.get('chat_id')), mid, '❌ Queue clear cheythu (/cq).')
        except Exception:
            pass
    return web.json_response({'ok': True, 'cleared': n, 'running': current['mid'] is not None})


async def probe(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    b = await req.json()
    try:
        c = await get_client()
        return web.json_response({'ok': True, 'tracks': await probe_tracks(c, b['chat_id'], b['message_ids'][:100])})
    except Exception as e:
        traceback.print_exc()
        return web.json_response({'ok': False, 'error': str(e)}, status=500)



# ───────────── /convert (added 2026-12-04) ─────────────
# Re-encodes one video to 1080p / 720p / 480p (H.264, audio + subtitles copied as they are),
# keeping only the audio and subtitle tracks the user picked. Separate from the rename flow:
# it only runs for jobs the bot sends with kind='convert'.
CONV_W = {1080: 1920, 720: 1280, 480: 854}
CONV_CRF = {1080: 23, 720: 24, 480: 25}
CONV_CAP = {1080: 3500, 720: 1800, 480: 900}  # kbps
CONV_FLOOR = {1080: 900, 720: 500, 480: 250}


def track_label(st):
    t = st.get('tags') or {}
    if st.get('codec_type') == 'audio':
        ch = st.get('channels') or 0
        chs = {1: '1.0', 2: '2.0', 6: '5.1', 8: '7.1'}.get(ch, f'{ch}ch' if ch else '')
        parts = [lang_of(st) or (t.get('language') or 'und'), t.get('title') or '',
                 ACODEC.get(st.get('codec_name'), (st.get('codec_name') or '').upper()), chs]
        out = []
        for x in parts:
            if x and x.lower() not in ' '.join(out).lower():
                out.append(x)
        return ' · '.join(out)
    return sub_label(st)


async def probe_av(c, chat, mid):
    """audio + subtitle track labels of one file, in stream order (reads only its first 2 MB)."""
    m = await c.get_messages(chat, mid)
    if not m or m.empty or not m.media:
        raise RuntimeError('file kittiyilla')
    media = m.document or m.video
    if not media:
        raise RuntimeError('video/document alla')
    p = os.path.join(TMP, 'probe_conv')
    try:
        fid = FileId.decode(media.file_id)
        loc = raw.types.InputDocumentFileLocation(id=fid.media_id, access_hash=fid.access_hash,
                                                  file_reference=fid.file_reference, thumb_size='')
        se = (await get_pool(c, fid.dc_id))[0]
        with open(p, 'wb') as f:
            for off in (0, CHUNK):
                r = await se.invoke(raw.functions.upload.GetFile(location=loc, offset=off, limit=CHUNK))
                f.write(r.bytes)
                if len(r.bytes) < CHUNK:
                    break
        ss = await asyncio.get_running_loop().run_in_executor(None, streams_of, p)
    finally:
        if os.path.exists(p):
            os.remove(p)
    return {'video': any(x.get('codec_type') == 'video' for x in ss),
            'audio': [track_label(x) for x in ss if x.get('codec_type') == 'audio'],
            'subs': [track_label(x) for x in ss if x.get('codec_type') == 'subtitle']}


def conv_name(name, res):
    stem = os.path.splitext(name or 'video')[0]
    new, n = re.subn(r'(?i)(?<![a-z0-9])(2160|1440|1080|720|576|480|360)p(?![a-z0-9])', f'{res}p', stem)
    if not n:
        new = f'{stem} {res}p'
    new = re.sub(r'(?i)(?<![a-z0-9])(x265|hevc|h[ ._]?265|av1|vp9)(?![a-z0-9])', 'x264', new)
    return re.sub(r'(?i)[ ._-]?(?<![a-z0-9])(10|12)[ ._-]?bit(?![a-z0-9])', '', new)


MP4_AUDIO = ('aac', 'mp3', 'ac3', 'eac3')
IMAGE_SUBS = ('hdmv_pgs_subtitle', 'dvd_subtitle', 'dvb_subtitle', 'xsub')


def enc_probe(path, keep_a, keep_s):
    ss = streams_of(path)
    vids = [x for x in ss if x.get('codec_type') == 'video']
    vk = next((k for k, x in enumerate(vids) if not (x.get('disposition') or {}).get('attached_pic')), None)
    if vk is None:
        raise RuntimeError('ee file-il video track illa')
    na = sum(1 for x in ss if x.get('codec_type') == 'audio')
    ns = sum(1 for x in ss if x.get('codec_type') == 'subtitle')
    a_idx = [k for k in (keep_a if keep_a is not None else range(na)) if 0 <= k < na]
    if na and not a_idx:
        a_idx = list(range(na))
    s_idx = [k for k in (keep_s if keep_s is not None else range(ns)) if 0 <= k < ns]
    auds = [x for x in ss if x.get('codec_type') == 'audio']
    subs = [x for x in ss if x.get('codec_type') == 'subtitle']
    # one audio + at most one text subtitle -> MP4 (H.264, faststart); anything else stays MKV
    mp4 = len(a_idx) <= 1 and len(s_idx) <= 1 and all((subs[k].get('codec_name') or '') not in IMAGE_SUBS for k in s_idx)
    dur, vkbps = 0.0, 0
    try:
        import subprocess
        r = subprocess.run([FFPROBE, '-v', 'error', '-show_entries', 'format=duration,bit_rate', '-of', 'json', path],
                           capture_output=True, timeout=60)
        fm = json.loads(r.stdout or b'{}').get('format', {})
        dur = float(fm.get('duration') or 0)
        tot = int(fm.get('bit_rate') or 0) or (int(os.path.getsize(path) * 8 / dur) if dur else 0)
        ab = sum(int(x.get('bit_rate') or (x.get('tags') or {}).get('BPS') or 192000)
                 for x in ss if x.get('codec_type') == 'audio')
        vkbps = max(tot - ab, 0) // 1000
    except Exception:
        pass
    v0 = vids[vk]
    try:
        n_, d_ = (v0.get('avg_frame_rate') or v0.get('r_frame_rate') or '0/1').split('/')
        fps = float(n_) / float(d_ or 1)
    except Exception:
        fps = 0
    return dict(ss=ss, vk=vk, a_idx=a_idx, s_idx=s_idx, auds=auds, subs=subs, mp4=mp4, dur=dur, vkbps=vkbps, fps=fps,
                src_h=int(v0.get('height') or 0))


def enc_out_args(P, base, res, codec='h264', target_mb=None):
    """ffmpeg output options + file for one quality; several of these share one decode in encode_multi."""
    vk, a_idx, s_idx, auds, mp4, dur, vkbps = P['vk'], P['a_idx'], P['s_idx'], P['auds'], P['mp4'], P['dur'], P['vkbps']
    out = base + ('.mp4' if mp4 else '.mkv')
    w = CONV_W[res]
    # output video never bigger than the source's video: cap at min(per-res cap, 85% of source video bitrate)
    cap = CONV_CAP[res]
    if vkbps:
        cap = max(min(cap, int(vkbps * 0.85)), CONV_FLOOR[res])
    cmd = ['-map', f'0:v:{vk}']
    for k in a_idx:
        cmd += ['-map', f'0:a:{k}']
    for k in s_idx:
        cmd += ['-map', f'0:s:{k}']
    hevc = codec == 'hevc'
    if target_mb and dur:
        # target size: total bits / duration, minus the audio we keep, ~3% container overhead
        akb = 0
        for k in a_idx:
            a = auds[k]
            ab_k = int(a.get('bit_rate') or (a.get('tags') or {}).get('BPS') or 192000) // 1000
            if mp4 and (a.get('codec_name') or '') not in MP4_AUDIO:
                ab_k = 192 if (a.get('channels') or 2) <= 2 else 384
            akb += ab_k
        vb = max(int(float(target_mb) * 8 * 1024 * 1024 * 0.97 / dur / 1000) - akb, 150)
        rate = ['-b:v', f'{vb}k', '-maxrate', f'{int(vb * 1.5)}k', '-bufsize', f'{vb * 2}k']
    elif hevc:
        hcap = int(cap * 0.7)
        rate = ['-crf', str(CONV_CRF[res] + 4), '-maxrate', f'{hcap}k', '-bufsize', f'{hcap * 2}k']
    else:
        rate = ['-crf', str(CONV_CRF[res]), '-maxrate', f'{cap}k', '-bufsize', f'{cap * 2}k']
    vcodec = ['-c:v', 'libx265', '-preset', 'veryfast', '-x265-params', 'log-level=error'] if hevc else \
        ['-c:v', 'libx264', '-preset', 'veryfast']
    cmd += ['-vf', f"scale='min({w},iw)':-2", *vcodec, *rate,
            '-pix_fmt', 'yuv420p', '-map_chapters', '0']
    if hevc and mp4:
        cmd += ['-tag:v', 'hvc1']
    if mp4:
        ac = (auds[a_idx[0]].get('codec_name') or '') if a_idx else ''
        cmd += ['-c:a', 'copy'] if ac in MP4_AUDIO else ['-c:a', 'aac', '-b:a', '192k' if (auds[a_idx[0]].get('channels') or 2) <= 2 else '384k']
        cmd += ['-c:s', 'mov_text', '-movflags', '+faststart', out]
    else:
        cmd += ['-c:a', 'copy', '-c:s', 'copy', out]
    return cmd, out


async def encode_multi(path, specs, keep_a, keep_s, on_prog, codec='h264', target_mb=None):
    """specs: [(res, base)]. Source decoded ONCE, every quality encoded in the same ffmpeg run.
    on_prog(info) gets a dict with per-quality output sizes, fps, speed, cpu."""
    P = await asyncio.get_running_loop().run_in_executor(None, enc_probe, path, keep_a, keep_s)
    cmd = [FFMPEG, '-y', '-v', 'error', '-nostdin', '-stats_period', '2', '-progress', 'pipe:1', '-i', path]
    outs = {}
    for res, base in specs:
        args, out = enc_out_args(P, base, res, codec, target_mb if len(specs) == 1 else None)
        cmd += args
        outs[res] = out
    p = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    err = bytearray()

    async def drain():
        while True:
            b = await p.stderr.read(4096)
            if not b:
                break
            err.extend(b)
            del err[:-4000]
    dt = asyncio.create_task(drain())
    t0, cur, kv = time.time(), 0.0, {}
    dur, fps = P['dur'], P['fps']
    while True:
        line = await p.stdout.readline()
        if not line:
            break
        k, _, v = line.decode(errors='replace').strip().partition('=')
        kv[k] = v
        if k == 'progress':
            fr = kv.get('frame', '')
            if fr.isdigit() and fps > 0:
                cur = int(fr) / fps
            elif kv.get('out_time_us', '').isdigit():
                cur = int(kv['out_time_us']) / 1e6
            sizes = {r: (os.path.getsize(o) if os.path.exists(o) else 0) for r, o in outs.items()}
            await on_prog(dict(cur=min(cur, dur) if dur else cur, dur=dur, el=time.time() - t0, speed=kv.get('speed', ''),
                               fps=kv.get('fps', ''), frame=fr, total_frames=int(dur * fps) if dur and fps else 0,
                               sizes=sizes, done=(v == 'end')))
    await p.wait()
    await dt
    if p.returncode != 0 or not all(os.path.exists(o) for o in outs.values()):
        for o in outs.values():
            if os.path.exists(o):
                os.remove(o)
        raise RuntimeError('convert aayilla: ' + bytes(err).decode(errors='replace')[-300:])
    return outs, P


async def encode(path, base, res, keep_a, keep_s, on_prog, codec='h264', target_mb=None):
    async def f(i):
        await on_prog(i['cur'], i['dur'], i['speed'], i['el'])
    outs, _ = await encode_multi(path, [(res, base)], keep_a, keep_s, f, codec, target_mb)
    return outs[res]


# ---- direct download link input for /convert (additive) ----
URL_HDR = {'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/124 Safari/537.36'}


def url_name(url, cd=None):
    from urllib.parse import urlparse, unquote
    if cd:
        m = re.search(r"filename\*\s*=\s*[^']*''([^;]+)", cd) or re.search(r'filename\s*=\s*"?([^";]+)"?', cd)
        if m:
            return os.path.basename(unquote(m.group(1).strip()))
    return os.path.basename(unquote(urlparse(url).path)) or 'video.mkv'


class LinkHTTPError(RuntimeError):
    pass


def check_media(r):
    ct = (r.headers.get('Content-Type') or '').lower()
    if r.status >= 400:
        raise LinkHTTPError(f'link error {r.status}')
    if ct.startswith('text/html') or ct.startswith('application/json'):
        raise RuntimeError('ithu direct download link alla (web page aanu varunnath)')


async def probe_url(url):
    """retries: file-to-link servers often answer 503/400 or hang while they wake up (2026-12-11)."""
    err = None
    t0 = time.time()  # the bot waits ~22 s for this answer, so keep all tries inside ~17 s
    for k in range(6):
        try:
            return await asyncio.wait_for(probe_url_once(url), max(17 - (time.time() - t0), 3))
        except LinkHTTPError as e:
            err = e
            if not re.search(r' (400|403|408|425|429|5\d\d)$', str(e)):
                raise
        except RuntimeError:
            raise
        except Exception as e:
            err = e or 'timeout'
        if time.time() - t0 > 14:
            break
        await asyncio.sleep(2)
    raise RuntimeError(f'link server respond cheyyunnilla ({err}), Retry nokk')


async def probe_url_once(url):
    """first 4 MB of a direct link → audio + subtitle labels, plus the file's name and size."""
    p = os.path.join(TMP, 'probe_url')
    try:
        async with ClientSession(timeout=ClientTimeout(total=60), headers=URL_HDR) as s:
            async with s.get(url, headers={'Range': 'bytes=0-4194303'}, allow_redirects=True) as r:
                check_media(r)
                size = 0
                cr = r.headers.get('Content-Range') or ''
                if '/' in cr and cr.rsplit('/', 1)[1].isdigit():
                    size = int(cr.rsplit('/', 1)[1])
                elif r.status == 200:
                    size = int(r.headers.get('Content-Length') or 0)
                name = url_name(str(r.url), r.headers.get('Content-Disposition'))
                got = 0
                with open(p, 'wb') as f:
                    async for chunk in r.content.iter_chunked(256 * 1024):
                        f.write(chunk)
                        got += len(chunk)
                        if got >= 4 * 1024 * 1024:
                            break
        ss = await asyncio.get_running_loop().run_in_executor(None, streams_of, p)
    finally:
        if os.path.exists(p):
            os.remove(p)
    return {'video': any(x.get('codec_type') == 'video' for x in ss),
            'audio': [track_label(x) for x in ss if x.get('codec_type') == 'audio'],
            'subs': [track_label(x) for x in ss if x.get('codec_type') == 'subtitle'],
            'name': name, 'size': size}


URL_PARTS = 8  # parallel connections for a direct link (most file hosts cap speed per connection)


async def url_download(url, path, prog):
    """direct link → disk. Uses URL_PARTS ranged connections at once when the server allows Range;
    otherwise one stream (url_download_one)."""
    total = 0
    url2 = url
    err = None
    for k in range(6):
        # bytes=0-0 gave 400 on some file-to-link hosts; ask 1 KB, and on the last tries no Range at all
        hdr = {'Range': 'bytes=0-1023'} if k < 4 else {}
        try:
            async with ClientSession(timeout=ClientTimeout(total=45), headers=URL_HDR) as s:
                async with s.get(url, headers=hdr, allow_redirects=True) as r:
                    check_media(r)
                    cr = r.headers.get('Content-Range') or ''
                    if r.status == 206 and '/' in cr and cr.rsplit('/', 1)[1].isdigit():
                        total = int(cr.rsplit('/', 1)[1])
                    url2 = str(r.url)
            err = None
            break
        except LinkHTTPError as e:
            err = e
            if not re.search(r' (400|403|408|425|429|5\d\d)$', str(e)):
                raise
        except RuntimeError:
            raise
        except Exception as e:
            err = e
            traceback.print_exc()
        await asyncio.sleep(4 + 4 * k)
    if err and isinstance(err, LinkHTTPError):
        raise RuntimeError(f'link server error tharunnu ({err}). Link expire aayo ennu nokk.')
    if total < 64 * 1024 * 1024:
        return await url_download_one(url, path, prog)
    free = shutil.disk_usage(TMP).free
    if total > free - 2 * 1024 ** 3:
        raise RuntimeError(f'server-il space illa ({human(total)} file, {human(free)} free)')
    n = URL_PARTS
    step = -(-total // n)
    ranges = [(k * step, min((k + 1) * step, total) - 1) for k in range(n)]
    done = [0] * n
    with open(path, 'wb') as f:
        f.truncate(total)
    lock = asyncio.Lock()

    async def part(k):
        a, b = ranges[k]
        tries = 0
        while a + done[k] <= b:
            try:
                async with ClientSession(timeout=ClientTimeout(total=None, sock_read=90), headers=URL_HDR) as s:
                    async with s.get(url2, headers={'Range': f'bytes={a + done[k]}-{b}'}) as r:
                        if r.status != 206:
                            raise RuntimeError(f'range illa ({r.status})')
                        with open(path, 'r+b') as f:
                            f.seek(a + done[k])
                            async for chunk in r.content.iter_chunked(1024 * 1024):
                                f.write(chunk)
                                done[k] += len(chunk)
                                async with lock:
                                    await prog(sum(done), total)
            except Exception as e:
                tries += 1
                if tries >= 8:
                    raise RuntimeError(f'link download fail (part {k + 1}): {e}')
                await asyncio.sleep(3)
    await asyncio.gather(*(part(k) for k in range(n)))
    if sum(done) < total:
        raise RuntimeError('download pakuthi nirthi')
    await prog(total, total)
    return path


async def url_download_one(url, path, prog):
    """stream a direct link to disk; resumes with Range after a dropped connection."""
    total, tries = 0, 0
    while True:
        have = os.path.getsize(path) if os.path.exists(path) else 0
        try:
            async with ClientSession(timeout=ClientTimeout(total=None, sock_read=120), headers=URL_HDR) as s:
                hdr = {'Range': f'bytes={have}-'} if have else {}
                async with s.get(url, headers=hdr, allow_redirects=True) as r:
                    check_media(r)
                    if have and r.status != 206:
                        have = 0  # server ignored Range: start over
                    if r.status == 206 and '/' in (r.headers.get('Content-Range') or ''):
                        t = r.headers['Content-Range'].rsplit('/', 1)[1]
                        total = int(t) if t.isdigit() else total
                    elif r.status == 200:
                        total = int(r.headers.get('Content-Length') or 0)
                    if total:
                        free = shutil.disk_usage(TMP).free
                        if total - have > free - 2 * 1024 ** 3:
                            raise RuntimeError(f'server-il space illa ({human(total)} file, {human(free)} free)')
                    with open(path, 'ab' if have else 'wb') as f:
                        cur = have
                        async for chunk in r.content.iter_chunked(1024 * 1024):
                            f.write(chunk)
                            cur += len(chunk)
                            await prog(cur, total or cur)
            if total and os.path.getsize(path) < total:
                raise RuntimeError('download pakuthi nirthi')
            await prog(os.path.getsize(path), os.path.getsize(path))
            return path
        except RuntimeError as e:
            if 'pakuthi' not in str(e):
                raise
            tries += 1
        except (asyncio.TimeoutError, OSError, Exception) as e:
            if isinstance(e, RuntimeError):
                raise
            tries += 1
        if tries >= 6:
            raise RuntimeError('link-il ninn download cheyyan pattiyilla')
        await asyncio.sleep(5)


TG_MAX = 2000 * 1024 * 1024  # bot upload limit (2 GB)

async def run_convert(job):
    """one download, ONE ffmpeg pass that encodes every picked quality (source decoded once, 2026-12-11),
    then each output uploaded in turn and removed after upload. Live detailed progress in the status message."""
    c = await get_client(fresh=True)
    chat, mid = job['chat_id'], job['status_msg_id']
    it = job['items'][0]
    rlist = [int(r) for r in (job.get('res_list') or [job['res']])]
    per = it.get('per') or {}
    done = job.setdefault('done_res', [])
    path = os.path.join(TMP, 'conv_in_' + re.sub(r'[\\/]', '_', it['file_name']))
    multi = len(rlist) > 1
    view.update(main='', next='', last=0)
    state['batch'] = {'total': len(rlist), 'i': 1, 'done': len(done), 'failed': 0, 't0': time.time(), 'n0': 0}
    allq = ' + '.join(f'{r}p' for r in rlist)
    fn = it['file_name']
    await edit(c, chat, mid, f'✅ Server online. Convert start cheyyunnu…\n📁 {fn} → {allq}')
    thumb = None
    try:
        thumb = await make_thumb(c, job.get('thumb_file_id'))
    except Exception:
        traceback.print_exc()
    names, bases = {}, {}
    for res in rlist:
        o = per.get(str(res)) or per.get(res) or {}
        names[res] = o.get('new_name') or (it.get('new_name') if not multi else None) or conv_name(fn, res)
        bases[res] = os.path.join(TMP, 'conv_out_' + re.sub(r'[\\/]', '_', names[res]))
    outs = {}
    sent, failed = [], []
    codec = job.get('codec') or 'h264'
    t_job = time.time()
    try:
        todo = [r for r in rlist if r not in done]
        # outputs a previous run already finished (encode done, upload not)
        for r in todo:
            ex = next((bases[r] + e for e in ('.mp4', '.mkv') if os.path.exists(bases[r] + e + '.ok')), None)
            if ex:
                outs[r] = ex
        need = [r for r in todo if r not in outs]
        attempt = 0
        while need:
            try:
                if not os.path.exists(path) or (it.get('url') and not os.path.exists(path + '.ok')):
                    head = f'{fn} → {allq}'
                    if it.get('url'):
                        await url_download(it['url'], path, Progress(c, chat, mid, head, '🌐 Link-il ninn downloading'))
                        open(path + '.ok', 'w').close()
                    else:
                        await fetch(c, chat, it, path, Progress(c, chat, mid, head, '📥 Downloading'))
                src_size = os.path.getsize(path)
                sinfo, sdims = await asyncio.get_running_loop().run_in_executor(None, src_info, path)
                last = [0.0]
                q = ' + '.join(f'{r}p' for r in need)
                await edit(c, chat, mid, f'📁 {fn}\n{sinfo}\n\n🔍 Encode start cheyyunnu…')
                await edit(c, chat, mid, f'📁 {fn}\n\n🔍 File check cheyyunnu…\n⚙️ {q} oru pass-il encode aakkum ({codec.upper()} veryfast)')

                async def eprog(i):
                    now = time.time()
                    if now - last[0] < 5 and not i['done']:
                        return
                    last[0] = now
                    cur, dur, el = i['cur'], i['dur'], i['el']
                    pct = min(cur * 100 / dur, 100) if dur else 0
                    rate = cur / el if el > 0 else 0
                    eta = (dur - cur) / rate if rate else 0
                    state['speed'] = f'⚙️ {i["speed"]}'
                    fr = f'{int(i["frame"]):,}' if i['frame'].isdigit() else '?'
                    tf = f' / {i["total_frames"]:,}' if i['total_frames'] else ''
                    lines = [f'📁 {fn}', f'📥 Source:', sinfo or f'📦 {human(src_size)}', '',
                             f'⚙️ Encoding {q} · oru pass ({codec.upper()} veryfast)',
                             f'{pbar(pct)} {pct:.1f}%',
                             f'🎞 Frame {fr}{tf} · {i["fps"] or "?"} fps · ⚡ {i["speed"] or "?"}',
                             f'⏱ {hms(cur)} / {hms(dur)} · ⌛ {hms(el)} kazhinju · ⏳ {hms(eta)} baaki',
                             f'🖥 CPU {round(state["cpu"])}% · RAM {human(mem()[0])}', '']
                    lines.append('📤 Output:')
                    for r in need:
                        sz = i['sizes'].get(r, 0)
                        est = f' (~{human(sz * dur / cur)} aavum)' if cur > 30 and dur else ''
                        od = out_dims(sdims, r)
                        warn = ' ⚠️ 2 GB kadakkum, x265 compress aakum' if cur > 30 and dur and sz * dur / cur > TG_MAX else ''
                        lines.append(f'🎬 {r}p{f" ({od})" if od else ""} {codec.upper()}: {human(sz)}{est}{warn}')
                    lines += ['', '📤 Encode kazhinjal ' + ', '.join(f'{r}p' for r in need) + ' orennam orennam upload aakum']
                    text = '\n'.join(lines)
                    state['progress'] = text
                    await edit(c, chat, mid, text)
                res_outs, _ = await encode_multi(path, [(r, bases[r]) for r in need], job.get('keep_audio'),
                                                 job.get('keep_subs'), eprog, codec=codec, target_mb=job.get('target_mb'))
                for r, o in res_outs.items():
                    open(o + '.ok', 'w').close()
                    outs[r] = o
                need = []
            except FloodWait as fw:
                wait = int(fw.value) + 5
                await edit(c, chat, mid, f'📁 {fn}\n\n⏳ Telegram flood wait: {hms(wait)} kazhinj thaane continue aakum…')
                await asyncio.sleep(wait)
            except Exception as e:
                attempt += 1
                traceback.print_exc()
                if attempt == 3:
                    for r in need:
                        failed.append(f'{r}p: {str(e)[-200:]}')
                    state['batch']['failed'] += len(need)
                    need = []
                    break
                await asyncio.sleep(10)
                c = await get_client(fresh=True)
        enc_time = time.time() - t_job
        if os.path.exists(path):  # encode over: free the disk before uploads
            os.remove(path)
        order = [r for r in rlist if r in outs]
        for qi, res in enumerate(order, 1):
            state['batch']['i'] = rlist.index(res) + 1
            out, name = outs[res], names[res]
            o = per.get(str(res)) or per.get(res) or {}
            tpl = o.get('caption') if o else it.get('caption')
            rest = order[qi:]
            view['next'] = (('✅ Ayachu: ' + ', '.join(sent) + '\n') if sent else '') + \
                           (('⏭ Upload queue: ' + ', '.join(f'{r}p ({human(os.path.getsize(outs[r]))})' for r in rest)) if rest else '')
            view['next'] = view['next'].strip()
            attempt = 0
            try:
                if os.path.getsize(out) > TG_MAX:
                    big = os.path.getsize(out)
                    small = os.path.splitext(out)[0] + '_x265' + os.path.splitext(out)[1]
                    phase = ['']
                    head = [f'📁 {name}', f'🎬 {res}p']
                    sprog = shrink_render(c, chat, mid, head, big, small, phase)
                    await edit(c, chat, mid, f'📁 {name}\n\n⚠️ {res}p {human(big)} aayi. x265 HEVC aakki 2 GB-il thazhe compress cheyyunnu…')
                    try:
                        for tgt in (1900, 1780):
                            phase[0] = f'🎞 x265 HEVC 10bit re-compress → ~{tgt} MB (same resolution)'
                            await shrink_video(out, small, tgt, sprog, 'video')
                            if os.path.getsize(small) <= TG_MAX:
                                break
                        os.replace(small, out)
                    except Exception:
                        traceback.print_exc()
                        if os.path.exists(small):
                            os.remove(small)
                while True:
                    try:
                        cap = f'<b>{html.escape(name)}</b>'
                        if tpl:
                            try:  # same caption template as rename; tags read from the converted file
                                cap = TAG_RE.sub(lambda m: f'⟦{m.group(1)}¦{m.group(2).replace("c", "")}¦{m.group(3)}⟧',
                                                 tpl.replace('.cvx', os.path.splitext(out)[1]))
                                cap = await fill_tags(cap, out) or f'<b>{html.escape(name)}</b>'
                            except Exception:
                                traceback.print_exc()
                        await send_out(c, chat, mid, out, name, cap, thumb, tpl)
                        break
                    except FloodWait as fw:
                        wait = int(fw.value) + 5
                        await edit(c, chat, mid, f'📁 {name}\n\n⏳ Telegram flood wait: {hms(wait)} kazhinj thaane continue aakum…')
                        await asyncio.sleep(wait)
                    except Exception:
                        attempt += 1
                        if attempt == 3:
                            raise
                        traceback.print_exc()
                        await asyncio.sleep(10)
                        c = await get_client(fresh=True)
                sent.append(f'{res}p')
                done.append(res)
                state['batch']['done'] = len(done)
                try:
                    save_job(job)  # a restart won't resend qualities already sent
                except Exception:
                    traceback.print_exc()
            except Exception as e:
                traceback.print_exc()
                failed.append(f'{res}p: {str(e)[-200:]}')
                state['batch']['failed'] += 1
            finally:
                for f in (out, out + '.ok'):
                    if os.path.exists(f):
                        os.remove(f)
        view['next'] = ''
        stamp = time.strftime(' · %H:%M IST', time.gmtime(time.time() + 19800))
        took = f'\n⏱ Encode {hms(enc_time)} · Motham {hms(time.time() - t_job)}'
        if not failed:
            state['last'] = f'✅ convert {allq}' + stamp
            await edit(c, chat, mid, f'✅ {allq} aakki ayachu: {fn}' + took)
        else:
            state['last'] = f'❌ convert fail' + stamp
            msg = f'⚠️ Convert: {fn}\n'
            if sent:
                msg += '✅ Ayachu: ' + ', '.join(sent) + '\n'
            await edit(c, chat, mid, msg + '❌ Fail: ' + '\n'.join(failed))
    finally:
        view['next'] = ''
        for f in (path, path + '.ok', thumb):
            if f and os.path.exists(f):
                os.remove(f)


# ---- extra tools (additive): auto-post, split upload, mediainfo, screenshots, sample, extract, trim, merge, link upload ----
PART_MAX = 1900 * 1024 * 1024  # aim for parts under the 2 GB bot limit


async def autopost(c, m):
    """copy a finished file to the saved channel when auto-post is on. Never raises."""
    ch = cfg.get('channel_id')
    if not m or not ch or not cfg.get('autopost'):
        return
    for _ in range(2):
        try:
            await c.copy_message(int(ch), m.chat.id, m.id)
            return
        except FloodWait as fw:
            await asyncio.sleep(int(fw.value) + 2)
        except Exception as e:
            traceback.print_exc()
            try:
                await c.send_message(m.chat.id, f'⚠️ Channel-il post cheyyan pattiyilla: {e}', parse_mode=ParseMode.DISABLED)
            except Exception:
                pass
            return


async def channel(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    b = await req.json()
    if 'channel_id' in b:
        cfg['channel_id'] = b['channel_id']
    if 'autopost' in b:
        cfg['autopost'] = bool(b['autopost'])
    title = ''
    if b.get('check') and cfg.get('channel_id'):
        try:
            c = await get_client()
            ch = await c.get_chat(int(cfg['channel_id']))
            title = ch.title or ''
            me = await c.get_me()
            mem = await c.get_chat_member(ch.id, me.id)
            st = str(getattr(mem, 'status', '')).lower()
            if 'admin' not in st and 'owner' not in st:
                return web.json_response({'ok': False, 'error': 'bot channel-il admin alla'}, status=500)
        except Exception as e:
            return web.json_response({'ok': False, 'error': f'channel kittiyilla: {e}'}, status=500)
    save_cfg()
    return web.json_response({'ok': True, 'title': title, 'channel_id': cfg.get('channel_id'),
                              'autopost': bool(cfg.get('autopost'))})


def ff_duration(path):
    import subprocess
    r = subprocess.run([FFPROBE, '-v', 'error', '-show_entries', 'format=duration', '-of', 'json', path],
                       capture_output=True, timeout=120)
    return float((json.loads(r.stdout or b'{}').get('format') or {}).get('duration') or 0)


async def run_ff(args, timeout=None, live=None):
    """live: dict(c, chat, mid, head=[lines], label, dur, out) -> detailed progress edits every 5 s."""
    if not live:
        p = await asyncio.create_subprocess_exec(FFMPEG, '-y', '-v', 'error', '-nostdin', *args,
                                                 stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, err = await asyncio.wait_for(p.communicate(), timeout)
        if p.returncode != 0:
            raise RuntimeError('ffmpeg: ' + (err or b'').decode(errors='replace')[-300:])
        return
    p = await asyncio.create_subprocess_exec(FFMPEG, '-y', '-v', 'error', '-nostdin', '-nostats', '-progress', 'pipe:1', *args,
                                             stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    err = bytearray()

    async def drain():
        while True:
            b = await p.stderr.read(4096)
            if not b:
                break
            err.extend(b)
            del err[:-4000]

    async def watch():
        t0, last, kv = time.time(), 0.0, {}
        dur = float(live.get('dur') or 0)
        while True:
            line = await p.stdout.readline()
            if not line:
                break
            k, _, v = line.decode(errors='replace').strip().partition('=')
            kv[k] = v
            if k != 'progress' or time.time() - last < 5:
                continue
            last = time.time()
            us = kv.get('out_time_us', '')
            cur = int(us) / 1e6 if us.lstrip('-').isdigit() and int(us) > 0 else 0
            el = time.time() - t0
            pct = min(cur * 100 / dur, 100) if dur else 0
            eta = (dur - cur) / (cur / el) if cur and el and dur else 0
            out = live.get('out')
            sz = os.path.getsize(out) if out and os.path.exists(out) else int(kv.get('total_size') or 0) if (kv.get('total_size') or '').isdigit() else 0
            est = f' (~{human(sz * dur / cur)} aavum)' if cur > 30 and dur and sz else ''
            state['speed'] = f'⚙️ {kv.get("speed", "")}'
            text = '\n'.join(x for x in [*live.get('head', []), '', live.get('label', '⚙️ Processing'),
                                          f'{pbar(pct)} {pct:.1f}%' if dur else None,
                                          f'⏱ {hms(cur)}' + (f' / {hms(dur)}' if dur else '') + f' · ⚡ {(kv.get("speed") or "?").strip()}',
                                          f'⌛ {hms(el)} kazhinju' + (f' · ⏳ {hms(eta)} baaki' if eta else ''),
                                          f'💾 Output: {human(sz)}{est}' if sz else None, sysline() or None] if x is not None)
            state['progress'] = text
            await edit(live['c'], live['chat'], live['mid'], text)
    dt = asyncio.create_task(drain())
    try:
        await asyncio.wait_for(watch(), timeout)
    except asyncio.TimeoutError:
        p.kill()
        raise RuntimeError('ffmpeg timeout')
    await p.wait()
    await dt
    if p.returncode != 0:
        raise RuntimeError('ffmpeg: ' + bytes(err).decode(errors='replace')[-300:])


async def split_file(path, parts):
    dur = await asyncio.get_running_loop().run_in_executor(None, ff_duration, path)
    if not dur:
        raise RuntimeError('split: duration kittiyilla')
    stem, ext = os.path.splitext(path)
    seg = dur / parts + 1
    await run_ff(['-i', path, '-map', '0', '-c', 'copy', '-f', 'segment', '-segment_time', f'{seg:.2f}',
                  '-reset_timestamps', '1', f'{stem}.part%02d{ext}'], timeout=3600)
    d = os.path.dirname(path)
    outs = sorted(os.path.join(d, f) for f in os.listdir(d)
                  if f.startswith(os.path.basename(stem) + '.part') and f.endswith(ext))
    return outs


async def tg_retry(make, tries=3, what='upload'):
    """run a Telegram call again on a break (-503 timeout, network); flood waits are waited out (2026-12-19)."""
    att = 0
    while True:
        try:
            return await make()
        except FloodWait as fw:
            await asyncio.sleep(int(fw.value) + 5)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            att += 1
            if att >= tries:
                raise
            print(f'{what} retry {att}/{tries - 1}:', e)
            traceback.print_exc()
            await asyncio.sleep(10)


async def send_out(c, chat, mid, out, name, cap, thumb, tpl=None, post=True, head=None):
    """upload one finished file; over ~1.9 GB it is cut into parts (no re-encode), each under the 2 GB limit."""
    ext = os.path.splitext(out)[1]
    size = os.path.getsize(out)
    if size <= TG_MAX:
        fname = name + ext
        m = await tg_retry(lambda: c.send_document(chat, out, thumb=thumb, file_name=fname, caption=cap, parse_mode=ParseMode.HTML,
                                  force_document=True, progress=as_fn(Progress(c, chat, mid, head or fname, '📤 Uploading'))))
        if post:
            await autopost(c, m)
        return
    n = -(-size // PART_MAX)
    await edit(c, chat, mid, f'✂️ {human(size)} aanu, 2 GB-il kooduthal. {n} part aakki ayakkunnu…')
    for _ in range(4):  # keyframes can make one part bigger: cut into one more part and try again
        parts = await split_file(out, n)
        if all(os.path.getsize(x) <= TG_MAX for x in parts):
            break
        for x in parts:
            os.remove(x)
        n += 1
    else:
        raise RuntimeError('2 GB-il thazhe ulla parts aakkan pattiyilla')
    try:
        for i, pth in enumerate(parts, 1):
            pname = f'{name} Part {i}'
            pcap = cap
            if tpl:
                try:
                    pc = TAG_RE.sub(lambda m: f'⟦{m.group(1)}¦{m.group(2).replace("c", "")}¦{m.group(3)}⟧',
                                    tpl.replace('.cvx', ext))
                    pcap = await fill_tags(pc, pth) or cap
                except Exception:
                    traceback.print_exc()
            pcap = f'{pcap}\n\n📦 Part {i}/{len(parts)}' if pcap else f'<b>{html.escape(pname)}</b>'
            m = await tg_retry(lambda: c.send_document(chat, pth, thumb=thumb, file_name=pname + ext, caption=pcap,
                                      parse_mode=ParseMode.HTML, force_document=True,
                                      progress=as_fn(Progress(c, chat, mid, (head + f'\n✂️ Part {i}/{len(parts)}') if head else pname + ext, '📤 Uploading'))))
            if post:
                await autopost(c, m)
            os.remove(pth)
    finally:
        for pth in parts:
            if os.path.exists(pth):
                os.remove(pth)


def fmt_rate(b):
    b = int(b or 0)
    return f'{b / 1e6:.2f} Mb/s' if b >= 1e6 else (f'{b // 1000} kb/s' if b else '')


def media_info(path, name, size):
    import subprocess
    r = subprocess.run([FFPROBE, '-v', 'error', '-show_format', '-show_streams', '-show_chapters', '-of', 'json', path],
                       capture_output=True, timeout=120)
    j = json.loads(r.stdout or b'{}')
    fm, ss = j.get('format') or {}, j.get('streams') or []
    if not ss:
        return None
    dur = float(fm.get('duration') or 0)
    SEP = '\x00'
    L = [f'📌 {name}', SEP, '🗒 General',
         f'Format: {(fm.get("format_long_name") or fm.get("format_name") or "").split(",")[0]}',
         f'File size: {human(size)}']
    if dur:
        L.append(f'Duration: {hms(int(dur))}')
        L.append(f'Overall bit rate: {fmt_rate(size * 8 / dur)}')
    if j.get('chapters'):
        L.append(f'Chapters: {len(j["chapters"])}')
    for st in ss:
        t, tags = st.get('codec_type'), st.get('tags') or {}
        rate = fmt_rate(st.get('bit_rate') or tags.get('BPS'))
        lang = lang_of(st) or tags.get('language') or ''
        if t == 'video' and not (st.get('disposition') or {}).get('attached_pic'):
            fps = st.get('avg_frame_rate') or st.get('r_frame_rate') or '0/1'
            try:
                a, b2 = fps.split('/'); fps = f'{int(a) / int(b2):.3f}'.rstrip('0').rstrip('.')
            except Exception:
                fps = ''
            bits = st.get('bits_per_raw_sample') or ('10' if '10' in (st.get('pix_fmt') or '') else '8')
            L += [SEP, '🎬 Video', f'Format: {(st.get("codec_name") or "").upper()} {st.get("profile") or ""}'.strip(),
                  f'Resolution: {st.get("width")}x{st.get("height")}', f'Frame rate: {fps} FPS' if fps else '',
                  f'Bit depth: {bits} bits', f'Bit rate: {rate}' if rate else '',
                  f'HDR: {st.get("color_transfer")}' if st.get('color_transfer') in ('smpte2084', 'arib-std-b67') else '']
        elif t == 'audio':
            ch = st.get('channels') or 0
            chs = {1: '1.0', 2: '2.0', 6: '5.1', 8: '7.1'}.get(ch, f'{ch}ch')
            L += [SEP, '🔊 Audio' + (f' #{st.get("index")}'),
                  f'Format: {ACODEC.get(st.get("codec_name"), (st.get("codec_name") or "").upper())} {chs}',
                  f'Language: {lang}' if lang else '', f'Title: {tags.get("title")}' if tags.get('title') else '',
                  f'Bit rate: {rate}' if rate else '',
                  f'Sampling rate: {int(st.get("sample_rate") or 0) / 1000:.1f} kHz' if st.get('sample_rate') else '',
                  'Default: Yes' if (st.get('disposition') or {}).get('default') else '']
        elif t == 'subtitle':
            L += [SEP, '💬 Subtitle', f'Format: {(st.get("codec_name") or "").upper()}',
                  f'Language: {lang}' if lang else '', f'Title: {tags.get("title")}' if tags.get('title') else '',
                  'Forced: Yes' if (st.get('disposition') or {}).get('forced') else '']
    return '\n'.join(x for x in L if x).replace(SEP, '')


async def head_file(c, chat, it, path, n=8):
    """first n MB of a Telegram file or a link (enough for mkv headers)."""
    if it.get('url'):
        async with ClientSession(timeout=ClientTimeout(total=90), headers=URL_HDR) as s:
            async with s.get(it['url'], headers={'Range': f'bytes=0-{n * CHUNK - 1}'}, allow_redirects=True) as r:
                check_media(r)
                size = 0
                cr = r.headers.get('Content-Range') or ''
                if '/' in cr and cr.rsplit('/', 1)[1].isdigit():
                    size = int(cr.rsplit('/', 1)[1])
                elif r.status == 200:
                    size = int(r.headers.get('Content-Length') or 0)
                got = 0
                with open(path, 'wb') as f:
                    async for ch in r.content.iter_chunked(256 * 1024):
                        f.write(ch); got += len(ch)
                        if got >= n * CHUNK:
                            break
        return size
    m = await c.get_messages(chat, it['message_id'])
    if not m or m.empty or not m.media:
        raise RuntimeError('file kittiyilla')
    media = m.document or m.video or m.audio
    fid = FileId.decode(media.file_id)
    loc = raw.types.InputDocumentFileLocation(id=fid.media_id, access_hash=fid.access_hash,
                                              file_reference=fid.file_reference, thumb_size='')
    se = (await get_pool(c, fid.dc_id))[0]
    with open(path, 'wb') as f:
        for k in range(n):
            r = await se.invoke(raw.functions.upload.GetFile(location=loc, offset=k * CHUNK, limit=CHUNK))
            f.write(r.bytes)
            if len(r.bytes) < CHUNK:
                break
    return media.file_size or 0


async def get_input(c, chat, mid, it, path, head):
    if os.path.exists(path + '.ok'):
        return path
    for att in range(3):  # whole download retried too (tools had no retry before 2026-12-19)
        try:
            if it.get('url'):
                await url_download(it['url'], path, Progress(c, chat, mid, head, '🌐 Link-il ninn downloading'))
            else:
                await fetch(c, chat, it, path, Progress(c, chat, mid, head, '📥 Downloading'))
            break
        except FloodWait as fw:
            await edit(c, chat, mid, f'📁 {head}\n\n⏳ Telegram flood wait: {hms(int(fw.value) + 5)} kazhinj thaane continue aakum…')
            await asyncio.sleep(int(fw.value) + 5)
        except Exception as e:
            if att == 2 or isinstance(e, LinkHTTPError):
                raise
            traceback.print_exc()
            await edit(c, chat, mid, f'📁 {head}\n\n⚠️ Download break aayi ({str(e)[:80]}). {att + 2}/3 try, 10s kazhinj veendum…')
            await asyncio.sleep(10)
    open(path + '.ok', 'w').close()
    return path


SUB_OUT = {'subrip': ('.srt', 'copy'), 'ass': ('.ass', 'copy'), 'ssa': ('.ssa', 'copy'), 'webvtt': ('.vtt', 'copy'),
           'mov_text': ('.srt', 'srt'), 'hdmv_pgs_subtitle': ('.sup', 'copy'), 'dvd_subtitle': ('.mks', 'copy'),
           'dvb_subtitle': ('.mks', 'copy')}
AUD_OUT = {'aac': '.m4a', 'ac3': '.ac3', 'eac3': '.eac3', 'mp3': '.mp3', 'opus': '.opus', 'flac': '.flac',
           'dts': '.dts', 'truehd': '.mka', 'vorbis': '.ogg'}


def safe(s):
    return re.sub(r'[\\/:*?"<>|]+', ' ', s or '').strip() or 'file'


async def shrink_video(src, out, target_mb, on_prog, mode='audio'):
    """make src fit near target_mb.
    mode 'audio': video copied untouched, audio tracks re-encoded to AAC at the rate that fits (no video loss).
    mode 'video': video re-encoded with HEVC (x265 preset faster, same resolution, much better than H.264 at the same size),
    audio tracks to AAC 128k (copied when already smaller). Subtitles always copied.
    on_prog(cur, dur, speed, elapsed) is called live. Returns the video kbps (0 for audio mode)."""
    import subprocess
    ss = await asyncio.get_running_loop().run_in_executor(None, streams_of, src)
    r = subprocess.run([FFPROBE, '-v', 'error', '-show_entries', 'format=duration', '-of', 'json', src],
                       capture_output=True, timeout=60)
    dur = float((json.loads(r.stdout or b'{}').get('format') or {}).get('duration') or 0)
    if not dur:
        raise RuntimeError('duration kittiyilla, re-encode pattilla')

    def kbps(x, dflt):
        t = x.get('tags') or {}
        return int(x.get('bit_rate') or t.get('BPS') or t.get('BPS-eng') or dflt) // 1000
    auds = [x for x in ss if x.get('codec_type') == 'audio']
    a_kb = [kbps(x, 192000) for x in auds]
    sub_kb = sum(kbps(x, 0) for x in ss if x.get('codec_type') == 'subtitle')
    target_kb = int(target_mb * 8 * 1024 * 1024 * 0.97 / dur / 1000)  # whole-file budget in kbps
    v0 = next((x for x in ss if x.get('codec_type') == 'video' and not ((x.get('disposition') or {}).get('attached_pic'))), {})
    try:
        n_, d_ = (v0.get('avg_frame_rate') or v0.get('r_frame_rate') or '0/1').split('/')
        fps = float(n_) / float(d_ or 1)
    except Exception:
        fps = 0
    vk = next((k for k, x in enumerate(x for x in ss if x.get('codec_type') == 'video')
               if not ((x.get('disposition') or {}).get('attached_pic'))), 0)
    cmd = [FFMPEG, '-y', '-v', 'error', '-nostdin', '-progress', 'pipe:1', '-i', src,
           '-map', f'0:v:{vk}', '-map', '0:a?', '-map', '0:s?', '-map_chapters', '0']
    vb = 0
    if mode == 'audio':
        vid_kb = os.path.getsize(src) * 8 / 1000 / dur - sum(a_kb) - sub_kb
        budget = target_kb - vid_kb - sub_kb
        if budget < 64 * max(len(auds), 1):
            raise RuntimeError('audio compress cheythalum 2 GB-il kayarilla')
        scale = min(1.0, budget / max(sum(a_kb), 1))
        cmd += ['-c:v', 'copy']
        for i, kb in enumerate(a_kb):
            rate = int(kb * scale)
            if scale >= 1.0:
                cmd += [f'-c:a:{i}', 'copy']
            else:
                ch = int(auds[i].get('channels') or 2)
                rate = max(64, min(rate, 384 if ch > 2 else 192))
                cmd += [f'-c:a:{i}', 'aac', f'-b:a:{i}', f'{rate}k']
    else:
        new_a = 0
        for i, kb in enumerate(a_kb):
            if kb <= 160:
                cmd += [f'-c:a:{i}', 'copy']
                new_a += kb
            else:
                ch = int(auds[i].get('channels') or 2)
                rate = 192 if ch > 2 else 128
                cmd += [f'-c:a:{i}', 'aac', f'-b:a:{i}', f'{rate}k']
                new_a += rate
        vb = target_kb - new_a - sub_kb
        if vb < 300:
            raise RuntimeError(f'audio thanne valuthaanu: video-kk {vb} kbps mathram, 2 GB-il aakkan pattilla')
        cmd += ['-c:v', 'libx265', '-preset', 'faster', '-b:v', f'{vb}k',
                '-x265-params', f'log-level=error:vbv-maxrate={int(vb * 1.5)}:vbv-bufsize={vb * 3}',
                '-pix_fmt', 'yuv420p10le']
    if out.lower().endswith('.mp4'):
        cmd += ['-movflags', '+faststart'] + (['-tag:v', 'hvc1'] if mode == 'video' else [])
    cmd += ['-c:s', 'copy', out]
    p = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    err = bytearray()

    async def drain():
        while True:
            b = await p.stderr.read(4096)
            if not b:
                break
            err.extend(b)
            del err[:-4000]
    dt = asyncio.create_task(drain())
    t0, cur, speed = time.time(), 0.0, ''
    while True:
        line = await p.stdout.readline()
        if not line:
            break
        k, _, v = line.decode(errors='replace').strip().partition('=')
        if k == 'frame' and v.isdigit() and fps > 0:
            cur = int(v) / fps
        elif k == 'out_time_us' and v.isdigit() and not fps:
            cur = int(v) / 1e6
        elif k == 'speed':
            speed = v
        elif k == 'progress':
            await on_prog(cur, dur, speed, time.time() - t0)
    await p.wait()
    await dt
    if p.returncode != 0 or not os.path.exists(out):
        raise RuntimeError('re-encode aayilla: ' + bytes(err).decode(errors='replace')[-300:])
    return vb


FMT_JS = 'H4sIAEI3LWsC/61ZW3PbxhV+169YezQGYIKgqKpuS1liHFeJ09pJainpTElKWpJLEhYIoLiYcgjM5LHtQx/avnbylr70tX8gP8W/oD+h39kLLpQ8aWeqGYGLs+e2Z8+ey6LXYxciEMuEr5kIMz/zRcq6p+zFxauXLlv4geiGfC3YSgSxSFKXpVGS+eHS29sTtzHGbJGHs8yPQibSmZ06bLvHWCKyPAnZeZYAFUAvEXHAZ8LuPeotXWY94uv42GqAnypwkLWgpwq6JOjxXrnXFPUsyxIpzghT4mvih4r493kkyVm5V9NnfJnaQumabvxstmK28LJ3sYYxNuOpYNY0CubWwEgYWU+npxaYPu3hd3LcQPQzHvizFqqvUf0d1DyciyTwQ9HCzjV2voOdwoQ3IlslUb5ctShSTZHuUsQRdi1p4WbLrgZroiagRT2L5m3FCKCJ1LCFHicNbOEFPFzmfCkkBmNDNrp+CpRTyYXNAp6mJw8NUnd/a/axpnTKh6fXtbSnPSK3JprhgDSSEImi5pr6ZOI2u4JxbxpruH7K2SoRi5OHTYF5EtSy+H1s1nQeovBeTtly0OvlqUiG/vwEbD0ae/78gxynQTS7IV9sW7cGG8dqAFoMcNp4OOfTQFz9KC9WI/8Y21meZtH6SqyjN35rpfAQCWTy2cUyW+Zr0l3589qUhq6SMxcLngdZxTvMg+CY9XoMO+AybWSXrXi6wrH0PI/xRDCeZ1F3LjIxy8TcZTdCxIynDGfbx/HF9oB3iZCwB0ZfLBapyFJJ99XFJ93+Eyb9LQ/9jCIWxS/Q/uqcpTIgMT+c+zORendDmI6AF9GLbB3YJMetw+IJG01UfJhFYZrRBAHNvIdomYnEpsBycmpijCON4K15bCbsLcMqBTGeD3BoIqk+69D5EeEyW7HSUFGwtW3usqmk5Aa3y6ZmWBQYa7ouMNTQOa60jGIRQstQbNgrKOG4OIcRtr4BImRajLeIkjM+W0FTl/lSpI6GktMoAu0EhHppan/9BbMfkBAPW2ib5TiOFOxhWMFcsp8iknPLxpzjxXm6sqMmU6mn5gpbgaWCKJ6ANBiqmaWZcbw8TFf+IoOxZ1gLTEp46gmX+TKBBknwDjZI4ZrKIrQsxjPGWRylvnQIOFsi3iLxCRYliNssWkjdZQZkLMAGRHkGk1gWcYb9mE3AGKCDY/w8PZHeqrcFkE7HpBhaY73E2DFwJll2Thprip1dV5h6vtxu31GudSuht97M8d5EfmhbljZMWcmq9ohEaRHVPsS7dEQB9ZvaV1SUagk+ipX5yzrlA+NYH8tzwdMo7InYT+k0LpJoDdNSScGopBiw84P+2UEfB7Qv8MSbJ18xYGZwdfYljfq3B/07hzXm2JbzM5uYKduR5dfk2IDALEjrdi+1x/Nt3z0sndE49a66k8fCHg5iZ2he1fxR6fR8uRjpemvnDiNQXRajS9795qD7i4lTsb2l0SExAMbokiaLfcNMW2WNVLhlqTTIgHXWo/4Ex18ZRr4fTliJ7FbjUJRsoNArK41lXyPCvkU+XfEwFIHy2x6DywqGlLjwbxGsEP+ZlO3J4RVcOYtYGqM2SlHs3GYiTMmKNyLG4btj3FkgePg5lt8wr7SMejWxHC/H2vBgKc8BPJSr8KInVfDYNeel7T0eworeSFtU2XC/sQtrqu40MzLZsZZB5jqWTqcn6UcFzKr6G49Gl+PJ5PF4Uozt0aWDfR4OPio2m83YK7KxtxbFKsvidDhw5OzYKcbb0WWJUdlb+khlzHIoUozIutgtm8zrMJdtCVDuiANzzW7cG/ecId6lKDAfp5POUC2T1vikHE9rAe0/iAOVR5K823ff/IgMuQoMzzsVvx2KkXc16cgy+O7cR6Nn3d9p01c47H/9g8YfaTfc4Y91Px5133/71/ff/q0YTDp4Le6C9qXkO8qNU1iqbGuO1L22m4fKlruP/Cfdqqb1RpfepLPfk4wdyqu3Kibt+jiF1N/kIhd2Em3ancsIGZqAk92428yHnLI/99SRZQ9O9KGdEni6A66DKqgePQJSdYgqDt2aCqvinomcBDdjOeHPJcyft7g+ODlpsU0RdLp9RJW+LLdQoFIRQ/GXnkmKfBxlK+Q2xheoWyjXpagCVKKTjCsFWwJL2YvtKRvEfI7V2qGqbFBoqOVCtGVBtO4AQ6R3Pj/POGx5iH05wMYcy1D2tZ/6KFOZrmCQXnkom0/Up7HcJXuzQk6umtRZlFPZxZcoBCG/f3B4hPBV7elbxe+lCO0VSrjWphKg0XKOLk8nnVPtgI0OFU1oQT1nIbvUQnWQEu0WeDqR7zXbSSor49/CbqmMli7b0LjOSapEMPFQFgnKehtasESmjTXVpY60G4f8DM12LnTRJNng6aVx4Gc21W+vxfLsNrY3zUP/uDO83N+WtlOMxpPxeCJ1H4/3H1ko/qylD+PrZM+se/L3h45hE965L3ADbb8PPHNSVbL6HFpWSV8uHk4Hcd08DiKOCljW5zLf5LLG3xI2pZ7yblrCkj/Rs3RoXUV3x+BS1ElzX4DsGb5ka4teLENoMo7k5txDvpMOm3SNVEiM7xfUODEvn33+6Tn1EtYrHvB3+F9Tj3bB134gByLIlzmNfo24yuechi+oZaHBWbgM/HRFw4/hiTyQ0Fc84dlKDr/Mwzd8Koef5m8IjjHUtL5K5oprlGAtNPoVR5coUjKD9Xzlm+Erah1xbGl8Dgwt7pNEhDM5+lQka8XhM7r2UMPXeZrq4bMECszkWlZcavJZOI/AnubRFdZ2uHp9pvsQ7cfX4/HU3t9KG2kfLSynLGCqAhYqYJwCZilgjwKmcIB+rX3a8D1/8cXrC3DdsjUPBqxl5YyvB7WpM0Hzlb1vOOquhtFhkUFteRh7UJufajElji4uPlf+Ym9kFJQKjDZeFr2MNiJ5jixlOxPyBbWsBTjadiBxgzYWwucJ26F0iHLTFPfSTykQ2JlkQamKLHiOKt7OdHmljevosCJ7BKOp40y0aV15/umQXuBIvuVBLnQu4BA0FUEg5oyuqig3cBORB+zhv7/725+YtIzLpDUfuuzhs3zuRwMFpvfzfIrGmLJNl2m7PaxjpuFvmmy6M2id40aYlCogUspeRMU+axxaVceksWATwmxUCmYqETtudolian8rhZbOcIxKBAAJkxqUcKzNYwKPBuMxlSwTieQMydv8vNkk2eqaBDk90Mb/oKBrR+3mhxG1dCnFchotoVrHW1piFYcTsZO6LqEtKUslpyp/WrZQ+r6tKoS3dYfYyACWZSL39vc5jnf2rmTbeU6BJAox5LTN+E319paqs6OgLkNdyqJgbnzFJTja6Cytc8DdqL4Wc59/Fi4iuyIzIbR534JJrN/UBRRb4cE8oH2/3t8CXo7D/W0r+FrldbscNsmsbkwSebNjg49pTRCCDvtPDuKif3REz4Of4/mzQzx++rMncXFErz+h+aNfF1+9+KWDgt43Jw1tihJcC6C7qBlEEN8XZ18/L24Pn/y0eDFOh/iVxF4m0ow0cKhuIhyqnQgfqEca9ah49vXze9AJRaM/+7p/dx5Amm5qNPWze9bcPyh+XvQPHUgDws6iamLtFJTByHTweyr25z0lFSCSip+dyDbQsK/iuIpsrrKNqxQCJ2wjDUs8rifmPu3jKJJpuV2zUJo3XklrwfY31qKb8wG15vpJprt3l2SxZVi1Q8pa+dtdxmSkFU5skg6LKMcTQSR93JxdY9YPnaHuZ6uOtqEzVktt7Z3SuBzQxOF9EwcH16ZgIwPIs0gxwQRTKAtUCs8FHn+kxx/w+PM/6PEvCviSpKBcYNXXHRLoNNipJCMdpK76pvZZ8coZIq6nw/HUo+bNX6suy+yICQr36fSXf0KJv/6dlABaQ7ohcprkEHemJe16dJWEpdO/+gDWqzxA6VN5vo5uW+O/brUTrlq3W0uvLlou6GaFIhvi8g3SIionlOpVvJtHm5BqWGRJGd3guiLAihaLOImmwvFkXp1GyE2Cv6VLGdQkxIh4v//u+xvx7ofvFwGE4Ad6T/ns5v13/xgwgjGKGTldS4KHDno9WWWqRK1buAfAmidRLNFUrl4Q+xC9nbzrhr5omeYoFwzCCkV2GKnmjxSnLJ/xJdoo5fWffPby7OrimaxSt5WZBjLcpv43Qo1wnKMgr2e4Sv/VcIE2UNNou6o3bX+8zGQZRcqipg/0xcox1R6k5WZV38lidkYrpw5IrGNEHyyLVh1DdZuCh2wZFTKSvb7UqhIMLZL20s5iNOiwX9rMK9gGebnfKKRo/MX0jZhlHs3aksRlO9DKUM7EaURIqPFa3Klrt6hriapR1qLKKGX52sxHtHhSB6o2ax11zUuTd+4h4CSyCZfFjwpVUoVW9aerRdRPgY/T3HdZt++0iiT1bUX63Lz6lnEjqR7YN1QC1uu9S3gmt+VEvXh0Z/6uoibrjW4mLSI4IXVyRp7u/+kOQ3EwfbYJnU0sZIqGTLw90Nyc+piTdwxYluRCfT0atOxTd/+Vkcz1N/lk4/LDcML5TIUrS9CBKjNNYJS2dpl9BUHqGqRtrOpj6DWOPHyg/AHPahZ2Kfe3jeUgdD1QYUsi6hsUbUKVtRol3wg8ETJ++H6iLzJKvF1Xn0uN5fWqyipQq7uE0WTnQiKgMlt6YPMqIvDIBnQbK78j5K0PAqP6HYU+EmuHalQy+TETQSoPrfq4o6DOsf4msTtJpr3vOkJtjDwDjdvFsFPg39wf3nu/N839YP5cRU60GWvQZtioD9wb6LMbUzlpkKW56/sI6/i/ul/4f9wqKG181MR04V3VxyQmqhbltm4bGnRrfiPqa7l29FPbaogG8mNOCNnmywOKDilGvTuNjxBmRgMcV3Kq4jkxIoU9DXHcRu6oJqtCq8oY1ZSqQpr5opqqSgS35cWqI6DVKgs2vnoiAGGqcR0IXIcc9ODwyGyMRDplBxRCZGei3fhUkXdY39kVocPngdsi6CqCLhF0mPX+2++t5t0QeJCD/gdVcFaWbCMAAA=='  # front lib/format.js (gzip+b64), for /unzip per-file name + caption (2026-12-24)


def zip_names(names, tpl, clean):
    """[(new_name_with_ext, caption_markers)] via the front's own format.js (node)."""
    import subprocess, base64 as _b, gzip as _g
    fp = os.path.join(BASE, 'fmt.mjs')
    src = _g.decompress(_b.b64decode(FMT_JS))
    if not os.path.exists(fp) or open(fp, 'rb').read() != src:
        open(fp, 'wb').write(src)
    js = ("import { newFileName, buildCaption, parseSE } from " + json.dumps('file://' + fp) + ";"
          "let d='';process.stdin.on('data',x=>d+=x).on('end',()=>{const a=JSON.parse(d);"
          "process.stdout.write(JSON.stringify(a.names.map(f=>{const r={fileName:f,...parseSE(f),oldCaption:null};"
          "return [newFileName(r,a.clean,[]),buildCaption(a.tpl,r,a.clean,[])];})));});")
    r = subprocess.run([shutil.which('node') or '/usr/local/bin/node', '--input-type=module', '-e', js], input=json.dumps({'names': names, 'tpl': tpl, 'clean': clean}).encode(),
                       capture_output=True, timeout=60)
    if r.returncode:
        raise RuntimeError('caption: ' + r.stderr.decode()[-200:])
    return json.loads(r.stdout)


async def run_unzip(c, chat, mid, path, work, fname, thumb, it):
    """/unzip (2026-12-24): extract a zip, upload every file inside (folders opened, files only), one at a time
    so the disk holds the zip + one extracted file."""
    import zipfile
    t_z = time.time()
    try:
        z = zipfile.ZipFile(path)
    except zipfile.BadZipFile:
        raise RuntimeError('Ithu zip file alla / zip pottiyathaanu')
    skip = lambda n: n.endswith('/') or '__MACOSX/' in n or os.path.basename(n) in ('.DS_Store', 'Thumbs.db', 'desktop.ini')
    nat = lambda n: [int(x) if x.isdigit() else x.lower() for x in re.split(r'(\d+)', n)]
    mem = sorted([m for m in z.infolist() if not m.is_dir() and not skip(m.filename) and m.file_size > 0], key=lambda m: nat(m.filename))
    if not mem:
        raise RuntimeError('Zip-il files onnum illa')
    if any(m.flag_bits & 1 for m in mem):
        raise RuntimeError('Zip password ittathaanu, extract cheyyan pattilla')
    a = it.get('args') or {}
    def dec(m):
        raw = m.filename
        if not (m.flag_bits & 0x800):  # cp437 names: try utf-8
            try:
                raw = raw.encode('cp437').decode('utf-8')
            except Exception:
                pass
        return raw
    bases = [os.path.basename(dec(m).replace('\\', '/')) or f'file{i}' for i, m in enumerate(mem, 1)]
    try:
        fmt = zip_names(bases, a.get('template'), bool(a.get('clean', True)))
    except Exception:
        traceback.print_exc()
        fmt = [[b0, None] for b0 in bases]
    total = sum(m.file_size for m in mem)
    n = len(mem)
    lst = '\n'.join(f'{k}. {fmt[k - 1][0] or bases[k - 1]} ({human(mem[k - 1].file_size)})' for k in range(1, min(n, 25) + 1))
    if n > 25:
        lst += f'\n… +{n - 25} files'
    await edit(c, chat, mid, f'📦 {fname}\n✅ Download kazhinju\n🗂 {n} files · {human(total)}\n\n{lst}\n\nOronnayi extract cheyth upload cheyyunnu…')
    await asyncio.sleep(3)
    done_b = 0
    try:
        os.remove(path + '.ok')
    except OSError:
        pass
    sent, failed, used = 0, [], set()
    loop = asyncio.get_running_loop()
    for i, m in enumerate(mem, 1):
        base = fmt[i - 1][0] or bases[i - 1]
        ocap = fmt[i - 1][1]
        stem, ext = os.path.splitext(base)
        k, nm = 2, base
        while nm.lower() in used:
            nm = f'{stem} ({k}){ext}'; k += 1
        used.add(nm.lower())
        stem, ext = os.path.splitext(nm)
        hd = (f'{fname}\n🗂 File {i}/{n} · ✅ {sent} ayachu{f" · ⚠️ {len(failed)} fail" if failed else ""}'
              f'\n📊 Motham: {human(done_b)} / {human(total)}\n📄 {nm} ({human(m.file_size)})')
        view.update(main='', next='', last=0)
        out = os.path.join(work, 'x_' + str(i) + (ext if re.fullmatch(r'\.[A-Za-z0-9]{1,6}', ext or '') else ''))
        try:
            xb = [0]

            def ex():
                with z.open(m) as src, open(out, 'wb') as dst:
                    while True:
                        b0 = src.read(4 << 20)
                        if not b0:
                            break
                        dst.write(b0)
                        xb[0] += len(b0)
            xp = Progress(c, chat, mid, hd, '📂 Extracting')
            fut = loop.run_in_executor(None, ex)
            while not fut.done():
                await asyncio.wait([fut], timeout=2)
                if not fut.done():
                    await xp(xb[0], m.file_size)
            await fut
            await xp(m.file_size, m.file_size)
            cap = f'<b>{html.escape(stem)}</b>'
            if ocap:
                try:
                    cc = TAG_RE.sub(lambda mm: f'⟦{mm.group(1)}¦{mm.group(2).replace("c", "")}¦{mm.group(3)}⟧', ocap)
                    cap = await fill_tags(cc, out) or cap
                except Exception:
                    traceback.print_exc()
            await send_out(c, chat, mid, out, safe(stem), cap, thumb, ocap, head=hd)
            sent += 1
            done_b += m.file_size
        except asyncio.CancelledError:
            raise
        except Exception as e:
            traceback.print_exc()
            failed.append(f'{nm}: {str(e)[-80:]}')
        finally:
            if os.path.exists(out):
                os.remove(out)
    z.close()
    msg = f'✅ Unzip kazhinju: {fname}\n📤 {sent}/{n} files ayachu · 💾 {human(done_b)}\n⌛ Motham samayam: {hms(time.time() - t_z)}'
    if failed:
        msg += '\n\n⚠️ Fail:\n' + '\n'.join(failed[:10])
    await edit(c, chat, mid, msg)
    if not it.get('url'):
        await drop_sent(c, chat, it.get('message_id'))


async def run_tool(job):
    c = await get_client(fresh=True)
    chat, mid, op = job['chat_id'], job['status_msg_id'], job['op']
    it = job['items'][0]
    a = job.get('args') or {}
    fname = it.get('file_name') or 'video.mkv'
    stem, ext = os.path.splitext(fname)
    ext = ext if re.fullmatch(r'\.[A-Za-z0-9]{2,4}', ext or '') else '.mkv'
    head = fname
    work = os.path.join(TMP, 'tool_' + str(int(time.time())))
    os.makedirs(work, exist_ok=True)
    path = os.path.join(work, 'in' + ext)
    title = {'mediainfo': '🧾 MediaInfo', 'shots': '📸 Screenshots', 'sample': '🎞 Sample', 'extract': '📤 Extract',
             'trim': '✂️ Trim', 'merge': '🔗 Merge', 'addaudio': '🔊 Add audio', 'upload': '⬆️ Link upload', 'unzip': '📦 Unzip'}.get(op, op)
    state['batch'] = {'total': 1, 'i': 1, 'done': 0, 'failed': 0, 't0': time.time(), 'n0': 0}
    await edit(c, chat, mid, f'✅ Server online. {title} start cheyyunnu…\n📁 {head}')
    thumb = None
    try:
        if op in ('trim', 'merge', 'addaudio', 'upload', 'unzip'):
            try:
                thumb = await make_thumb(c, job.get('thumb_file_id'))
            except Exception:
                traceback.print_exc()
        loop = asyncio.get_running_loop()

        async def file_caption(out, name):
            cap = f'<b>{html.escape(name)}</b>'
            if it.get('caption'):
                try:
                    cc = TAG_RE.sub(lambda m: f'⟦{m.group(1)}¦{m.group(2).replace("c", "")}¦{m.group(3)}⟧',
                                    it['caption'].replace('.cvx', os.path.splitext(out)[1]))
                    cap = await fill_tags(cc, out) or cap
                except Exception:
                    traceback.print_exc()
            return cap

        if op == 'mediainfo':
            hp = os.path.join(work, 'head' + ext)
            size = await tg_retry(lambda: head_file(c, chat, it, hp), what='mediainfo read')
            txt = await loop.run_in_executor(None, media_info, hp, fname, size)
            if not txt:  # header not at the start (mp4): read the whole file
                await get_input(c, chat, mid, it, path, head)
                txt = await loop.run_in_executor(None, media_info, path, fname, os.path.getsize(path))
            if not txt:
                raise RuntimeError('media info vaayikkan pattiyilla')
            for k in range(0, len(txt), 3900):
                await c.send_message(chat, f'<pre>{html.escape(txt[k:k + 3900])}</pre>', parse_mode=ParseMode.HTML)
            await edit(c, chat, mid, f'✅ MediaInfo ayachu: {fname}')
            if not it.get('url'):
                await drop_sent(c, chat, it.get('message_id'))
            return

        if op == 'addaudio' and (job.get('extra') or []):
            # both videos download together; the second one shows under the divider
            x0 = job['extra'][0]
            xp0 = os.path.join(work, 'src' + (os.path.splitext(x0.get('file_name') or '')[1] or '.mkv'))
            view.update(main='', next='', last=0)
            p2 = Progress(c, chat, mid, x0.get('file_name') or 'audio video', '📥')
            p2.muted = True

            async def get_src():
                async def once():
                    if x0.get('url'):
                        await url_download(x0['url'], xp0, p2)
                    else:
                        await fetch(c, chat, x0, xp0, p2)
                await tg_retry(once, what='second video download')
                open(xp0 + '.ok', 'w').close()
            await asyncio.gather(get_input(c, chat, mid, it, path, head), get_src())
            view.update(main='', next='', last=0)
        await get_input(c, chat, mid, it, path, head)
        if op == 'unzip':
            await run_unzip(c, chat, mid, path, work, fname, thumb, {**it, 'args': a})
            return
        dur = await loop.run_in_executor(None, ff_duration, path)
        sinfo, _ = await loop.run_in_executor(None, src_info, path)
        H = [f'📁 {head}', sinfo] if sinfo else [f'📁 {head}']

        def L(label, out=None, d=None):
            return dict(c=c, chat=chat, mid=mid, head=H, label=label, dur=dur if d is None else d, out=out)
        if op not in ('mediainfo',):
            await edit(c, chat, mid, '\n'.join(H) + f'\n\n{title} start cheyyunnu…')

        if op == 'shots':
            n = max(1, min(int(a.get('n') or 6), 10))
            if not dur:
                raise RuntimeError('duration kittiyilla')
            await edit(c, chat, mid, '\n'.join(H) + f'\n\n📸 {n} screenshots edukkunnu…')
            from pyrogram.types import InputMediaPhoto
            pics = []
            for i in range(n):
                t = dur * (i + 1) / (n + 1)
                op_ = os.path.join(work, f'shot{i:02d}.jpg')
                await run_ff(['-ss', f'{t:.2f}', '-i', path, '-frames:v', '1', '-vf', "scale='min(1920,iw)':-2", '-q:v', '2', op_],
                             timeout=300)
                if os.path.exists(op_):
                    pics.append((op_, hms(int(t))))
                await edit(c, chat, mid, '\n'.join(H) + f'\n\n📸 Screenshot {i + 1}/{n}\n{pbar((i + 1) * 100 / n)} {(i + 1) * 100 / n:.0f}%\n{sysline()}')
            if not pics:
                raise RuntimeError('screenshot edukkan pattiyilla')
            await tg_retry(lambda: c.send_media_group(chat, [InputMediaPhoto(p, caption=(f'{fname}' if k == 0 else '') + f'\n⏱ {tt}')
                                            for k, (p, tt) in enumerate(pics)]))
            await edit(c, chat, mid, f'✅ {len(pics)} screenshots ayachu: {fname}')
            return

        if op == 'sample':
            ln = max(5, min(int(a.get('len') or 30), 120))
            st = max(0.0, dur * 0.4) if dur > ln * 2 else 0.0
            out = os.path.join(work, safe(stem) + ' (Sample).mp4')
            await edit(c, chat, mid, '\n'.join(H) + f'\n\n🎞 {ln} sec sample undaakkunnu…')
            try:
                await run_ff(['-ss', f'{st:.2f}', '-i', path, '-t', str(ln), '-map', '0:v:0', '-map', '0:a:0?',
                              '-c:v', 'copy', '-c:a', 'aac', '-b:a', '160k', '-ac', '2', '-sn',
                              '-movflags', '+faststart', '-tag:v', 'hvc1' if any(x.get('codec_name') == 'hevc' for x in await loop.run_in_executor(None, streams_of, path) if x.get('codec_type') == 'video') else 'avc1', out], timeout=600,
                             live=L(f'🎞 {ln} sec sample (copy)', out, ln))
            except Exception:
                await run_ff(['-ss', f'{st:.2f}', '-i', path, '-t', str(ln), '-map', '0:v:0', '-map', '0:a:0?',
                              '-vf', "scale='min(1280,iw)':-2", '-c:v', 'libx264', '-preset', 'veryfast', '-crf', '23',
                              '-pix_fmt', 'yuv420p', '-c:a', 'aac', '-b:a', '160k', '-ac', '2', '-sn',
                              '-movflags', '+faststart', out], timeout=900, live=L(f'🎞 {ln} sec sample (H.264 encode)', out, ln))
            await tg_retry(lambda: c.send_video(chat, out, caption=f'🎞 Sample ({ln}s) · {fname}', supports_streaming=True,
                               file_name=os.path.basename(out),
                               progress=as_fn(Progress(c, chat, mid, os.path.basename(out), '📤 Uploading'))))
            await edit(c, chat, mid, f'✅ Sample ayachu: {fname}')
            return

        if op == 'extract':
            ss = await loop.run_in_executor(None, streams_of, path)
            auds = [x for x in ss if x.get('codec_type') == 'audio']
            subs = [x for x in ss if x.get('codec_type') == 'subtitle']
            ka = [k for k in (a.get('keep_a') or []) if 0 <= k < len(auds)]
            ks = [k for k in (a.get('keep_s') or []) if 0 <= k < len(subs)]
            if not ka and not ks:
                raise RuntimeError('onnum select cheythilla')
            sent = 0
            for kind, idxs, lst in (('a', ka, auds), ('s', ks, subs)):
                for k in idxs:
                    st = lst[k]
                    cn = st.get('codec_name') or ''
                    lab = safe(track_label(st).replace(' · ', ' - '))
                    if kind == 'a':
                        oe, cc = AUD_OUT.get(cn, '.mka'), 'copy'
                    else:
                        oe, cc = SUB_OUT.get(cn, ('.mks', 'copy'))
                    out = os.path.join(work, f'{safe(stem)} - {lab}{oe}')
                    await run_ff(['-i', path, '-map', f'0:{kind}:{k}', f'-c:{kind}', cc,
                                  *(['-vn', '-sn'] if kind == 'a' else ['-vn', '-an']), out], timeout=1800,
                                 live=L(f'📤 Extract {sent + 1}/{len(ka) + len(ks)}: {lab}{oe}', out))
                    await tg_retry(lambda: c.send_document(chat, out, file_name=os.path.basename(out), force_document=True,
                                          caption=f'{"🔊" if kind == "a" else "💬"} {track_label(st)}',
                                          progress=as_fn(Progress(c, chat, mid, os.path.basename(out), '📤 Uploading'))))
                    os.remove(out)
                    sent += 1
            await edit(c, chat, mid, f'✅ {sent} track ayachu: {fname}')
            return

        if op == 'trim':
            s0, e0 = float(a.get('start') or 0), float(a.get('end') or 0)
            if dur and (e0 <= 0 or e0 > dur):
                e0 = dur
            if e0 <= s0:
                raise RuntimeError('end time start-ine kaal valuthaavanam')
            name = it.get('new_name') or f'{stem} (Trim)'
            out = os.path.join(work, 'trim' + ext)
            await run_ff(['-ss', f'{s0:.3f}', '-i', path, '-t', f'{e0 - s0:.3f}', '-map', '0', '-c', 'copy',
                          '-avoid_negative_ts', 'make_zero', *(['-movflags', '+faststart'] if ext.lower() in ('.mp4', '.m4v', '.mov') else []), out],
                         timeout=1800, live=L(f'✂️ {hms(int(s0))} → {hms(int(e0))} cut cheyyunnu (re-encode illa)', out, e0 - s0))
            os.remove(path)
            await send_out(c, chat, mid, out, safe(name), await file_caption(out, name), thumb, it.get('caption'), post=False)
            await edit(c, chat, mid, f'✅ Trim ayachu: {name}')
            return

        if op == 'merge':
            extra = job.get('extra') or []
            if not extra:
                raise RuntimeError('cherkkan audio/subtitle onnum ayachilla')
            ins, maps, meta = ['-i', path], ['-map', '0'], []
            na = sum(1 for x in await loop.run_in_executor(None, streams_of, path) if x.get('codec_type') == 'audio')
            ns = sum(1 for x in await loop.run_in_executor(None, streams_of, path) if x.get('codec_type') == 'subtitle')
            for k, x in enumerate(extra, 1):
                xe = os.path.splitext(x.get('file_name') or '')[1] or '.bin'
                xp = os.path.join(work, f'x{k}{xe}')
                await get_input(c, chat, mid, x, xp, x.get('file_name') or f'file {k}')
                xs = await loop.run_in_executor(None, streams_of, xp)
                ins += ['-i', xp]
                ttl = os.path.splitext(x.get('file_name') or '')[0]
                if any(s_.get('codec_type') == 'audio' for s_ in xs):
                    maps += ['-map', f'{k}:a']
                    meta += [f'-metadata:s:a:{na}', f'title={x.get("title") or ttl}']
                    if x.get('lang'):
                        meta += [f'-metadata:s:a:{na}', f'language={x["lang"]}']
                    na += 1
                elif any(s_.get('codec_type') == 'subtitle' for s_ in xs):
                    maps += ['-map', f'{k}:s']
                    meta += [f'-metadata:s:s:{ns}', f'title={x.get("title") or ttl}']
                    if x.get('lang'):
                        meta += [f'-metadata:s:s:{ns}', f'language={x["lang"]}']
                    ns += 1
                else:
                    raise RuntimeError(f'{x.get("file_name")}: audio/subtitle alla')
            name = it.get('new_name') or stem
            out = os.path.join(work, 'merged.mkv')
            await run_ff([*ins, *maps, '-map_chapters', '0', '-c', 'copy', *meta, out], timeout=3600,
                         live=L(f'🔗 {len(extra)} track cherkkunnu (re-encode illa)', out))
            os.remove(path)
            await send_out(c, chat, mid, out, safe(name), await file_caption(out, name), thumb, it.get('caption'))
            await edit(c, chat, mid, f'✅ Merge aakki ayachu: {name}')
            return

        if op == 'addaudio':
            # every audio track of a second video added to the main one (main keeps its own tracks); no re-encode
            x = (job.get('extra') or [None])[0]
            if not x:
                raise RuntimeError('audio edukkenda video ayachilla')
            xe = os.path.splitext(x.get('file_name') or '')[1] or '.mkv'
            xp = os.path.join(work, 'src' + xe)
            await get_input(c, chat, mid, x, xp, x.get('file_name') or 'audio video')
            xa_all = [s_ for s_ in await loop.run_in_executor(None, streams_of, xp) if s_.get('codec_type') == 'audio']
            if not xa_all:
                raise RuntimeError(f'{x.get("file_name")}: ithil audio track illa')
            xk = x.get('keep_a')
            xk = [k for k in (xk if xk is not None else range(len(xa_all))) if 0 <= k < len(xa_all)] or list(range(len(xa_all)))
            xa = [xa_all[k] for k in xk]
            na_main = sum(1 for s_ in await loop.run_in_executor(None, streams_of, path) if s_.get('codec_type') == 'audio')
            mk = a.get('keep_a')
            if mk is None:
                mmap = ['-map', '0']
                kept_main = na_main
            else:
                mk = [k for k in mk if 0 <= k < na_main]
                mmap = ['-map', '0:v?']
                for k in mk:
                    mmap += ['-map', f'0:a:{k}']
                mmap += ['-map', '0:s?', '-map', '0:t?']
                kept_main = len(mk)
            smap = []
            for k in xk:
                smap += ['-map', f'1:a:{k}']
            out = os.path.join(work, 'addaudio.mkv')
            await run_ff(['-i', path, '-i', xp, *mmap, *smap, '-map_chapters', '0',
                          '-c', 'copy', '-disposition:a', '0', '-disposition:a:0', 'default', out], timeout=3600,
                         live=L(f'🔊 Main-il {kept_main} audio nilkkum + {len(xa)} puthiya audio add cheyyunnu (re-encode illa)', out))
            os.remove(path)
            os.remove(xp)
            if os.path.getsize(out) > TG_MAX:
                # over the 2 GB bot limit: re-encode the video at its own resolution to fit under 2 GB
                big = os.path.getsize(out)
                small = os.path.join(work, 'addaudio_small.mkv')
                phase = ['']
                sprog = shrink_render(c, chat, mid, H, big, small, phase)
                await edit(c, chat, mid, f'📁 {head}\n\n⚙️ {human(big)} aayi. Aadyam audio mathram compress cheyyunnu (video thodilla)…')
                done_ok = False
                try:
                    phase[0] = '🔊 Audio compress (video same quality)'
                    await shrink_video(out, small, 1950, sprog, 'audio')
                    done_ok = os.path.getsize(small) <= TG_MAX
                except RuntimeError as e:
                    print('audio shrink:', e)
                if not done_ok:
                    for tgt in (1900, 1780):
                        phase[0] = f'🎞 x265 HEVC 10bit encode → ~{tgt} MB (same resolution)'
                        await shrink_video(out, small, tgt, sprog, 'video')
                        if os.path.getsize(small) <= TG_MAX:
                            break
                os.remove(out)
                out = small
            name = it.get('new_name') or stem
            await send_out(c, chat, mid, out, safe(name), await file_caption(out, name), thumb, it.get('caption'))
            await edit(c, chat, mid, f'✅ {len(xa)} audio add aakki ayachu: {name}')
            return

        if op == 'upload':
            name = it.get('new_name') or stem
            out = os.path.join(work, 'up' + ext)
            os.rename(path, out)
            await send_out(c, chat, mid, out, safe(name), await file_caption(out, name), thumb, it.get('caption'))
            await edit(c, chat, mid, f'✅ Upload aayi: {name}{ext}')
            return
        raise RuntimeError(f'ariyatha tool: {op}')
    except Exception as e:
        traceback.print_exc()
        await edit(c, chat, mid, f'⚠️ {title} fail aayi: {fname}\n{str(e)[-300:]}')
    finally:
        state['last'] = f'{title}' + time.strftime(' · %H:%M IST', time.gmtime(time.time() + 19800))
        shutil.rmtree(work, ignore_errors=True)
        if thumb and os.path.exists(thumb):
            os.remove(thumb)



# ---- userbot login page (additive): the owner signs in their own Telegram account; session kept on disk ----
UB = {'client': None, 'phone': None, 'hash': None}
ULOGIN_HTML = """<!doctype html><html><head><meta name=viewport content="width=device-width,initial-scale=1"><title>Userbot login</title>
<style>body{font-family:system-ui;background:#0f1115;color:#eee;max-width:420px;margin:40px auto;padding:0 18px}
input,button{width:100%;padding:14px;margin:8px 0;border-radius:10px;border:1px solid #333;background:#1a1d24;color:#eee;font-size:17px;box-sizing:border-box}
button{background:#2b7cff;border:0;font-weight:600}#m{margin-top:14px;white-space:pre-wrap}.h{display:none}</style></head><body>
<h2>🔐 Userbot login</h2><p>Ninte Telegram account. Number, OTP, 2-step password ivide mathram adikkuka.</p>
<div id=s1><input id=ph placeholder="+91XXXXXXXXXX" inputmode=tel><button onclick="go('send',{phone:ph.value},'s2')">OTP ayakk</button></div>
<div id=s2 class=h><input id=cd placeholder="Telegram OTP" inputmode=numeric><button onclick="go('code',{code:cd.value},'s3')">Verify</button></div>
<div id=s3 class=h><input id=pw type=password placeholder="2-step verification password"><button onclick="go('pass',{password:pw.value},'')">Login</button></div>
<div id=m></div><script>
const k=new URLSearchParams(location.search).get('k')||location.pathname.split('/').pop();
async function go(a,b,nx){m.textContent='⏳...';let j;try{const r=await fetch('/ulogin/'+a+'?k='+encodeURIComponent(k),{method:'POST',body:JSON.stringify(b)});j=await r.json();}catch(e){j={ok:false,msg:'⚠️ Server error, onnude try cheyyu'};}
m.textContent=j.msg||'';if(!j.ok)return;for(const i of['s1','s2','s3'])document.getElementById(i).classList.add('h');
const n=j.next||nx;if(n)document.getElementById(n).classList.remove('h');}
</script></body></html>"""


def ub_ok(req):
    k = req.match_info.get('k') or req.query.get('k') or ''
    return bool(cfg.get('ulogin_key')) and k == cfg['ulogin_key']


async def ulogin_page(req):
    if not ub_ok(req):
        return web.Response(text='Link expired', status=403)
    return web.Response(text=ULOGIN_HTML, content_type='text/html')


async def ub_client():
    if UB['client'] is None:
        UB['client'] = Client('userbot', api_id=int(cfg['api_id']), api_hash=cfg['api_hash'], workdir=BASE,
                              device_model='SK4MV linker', no_updates=True)
    c = UB['client']
    if not c.is_connected:
        await c.connect()
    return c


async def ulogin_step(req):
    if not ub_ok(req):
        return web.json_response({'ok': False, 'msg': 'Link expired'}, status=403)
    from pyrogram.errors import SessionPasswordNeeded
    step = req.match_info['step']
    b = json.loads((await req.text()) or '{}')
    try:
        c = await ub_client()
        if step == 'send':
            UB['phone'] = re.sub(r'[^\d+]', '', b.get('phone') or '')
            sc = await c.send_code(UB['phone'])
            UB['hash'] = sc.phone_code_hash
            return web.json_response({'ok': True, 'msg': '📩 Telegram-il OTP vannu. Athu adikk.'})
        if step == 'code':
            try:
                await c.sign_in(UB['phone'], UB['hash'], re.sub(r'\D', '', b.get('code') or ''))
            except SessionPasswordNeeded:
                return web.json_response({'ok': True, 'msg': '🔑 2-step password adikk.'})
        elif step == 'pass':
            await c.check_password(b.get('password') or '')
        me = await c.get_me()
        cfg['userbot_id'] = me.id
        cfg.pop('ulogin_key', None)
        save_cfg()
        return web.json_response({'ok': True, 'next': '', 'msg': f'✅ Login aayi: {me.first_name} (@{me.username or me.id}). Ee page close cheyyam.'})
    except Exception as e:
        return web.json_response({'ok': False, 'msg': f'⚠️ {type(e).__name__}: {e}'})


# ---- /link (additive): userbot forwards the group file to @reaperfiletolinkbot, the link is wrapped behind our own page ----
LINK_API = 'https://sk4mv.bots-5e5.workers.dev/new'
REAPER = 'reaperfiletolinkbot'
LINK_RE = re.compile(r'https?://[^\s<>"\']*reaperzclub[^\s<>"\']*')
UB_LOCK = asyncio.Lock()


async def ub_start():
    c = await ub_client()
    if not cfg.get('userbot_id'):
        raise RuntimeError('userbot login aayittilla')
    if not getattr(c, 'me', None):
        c.me = await c.get_me()
    return c


V5BOT = 'FileToLinkV5Bot'
V5_RE = re.compile(r'https?://[^\s<>"\']*/dl/\d+\?code=[A-Za-z0-9-]+')


async def reaper_alive():
    try:
        async with ClientSession(timeout=ClientTimeout(total=10)) as s:
            async with s.get('https://f2l3.reaperzclub.dpdns.org/', allow_redirects=False) as r:
                return r.status < 500
    except Exception:
        return False


async def ask_link_bot(ub, botname, chat, mid, rx, wait):
    last = 0
    async for x in ub.get_chat_history(botname, limit=1):
        last = x.id
    if not last:
        await ub.send_message(botname, '/start')
        await asyncio.sleep(3)
        async for x in ub.get_chat_history(botname, limit=1):
            last = x.id
    await ub.forward_messages(botname, chat, mid)
    joined = False
    for _ in range(wait // 2):
        await asyncio.sleep(2)
        async for x in ub.get_chat_history(botname, limit=5):
            if x.id <= last or x.outgoing:
                continue
            blob = (x.text or x.caption or '') + ' '
            for e in (x.entities or []) + (x.caption_entities or []):
                if getattr(e, 'url', None):
                    blob += e.url + ' '
            if x.reply_markup and getattr(x.reply_markup, 'inline_keyboard', None):
                for row in x.reply_markup.inline_keyboard:
                    for b in row:
                        if b.url:
                            blob += b.url + ' '
            hits = rx.findall(blob)
            if hits:
                return list(dict.fromkeys(hits))
            if 'join' in blob.lower() and not joined:
                # bot wants us in its channel first: join every t.me link it shows, then send the file again
                for ch in dict.fromkeys(re.findall(r't\.me/([A-Za-z0-9_]{4,})', blob)):
                    try:
                        await ub.join_chat(ch)
                    except Exception:
                        traceback.print_exc()
                joined = True
                await asyncio.sleep(2)
                last = x.id
                await ub.forward_messages(botname, chat, mid)
                break
    return []


async def do_link(d):
    if d.get('raw'):
        print('LINKRAW', d['raw'], flush=True)
    chat, mid, cmd_mid = int(d['chat_id']), int(d['message_id']), int(d['cmd_id'])
    thread = d.get('thread_id')
    bot = await get_client()
    ub = None
    note = None
    try:
        ub = await ub_start()
        # posted by the userbot (a person) so the relay bot copies it to the user's DM
        note = await ub.send_message(chat, '⏳ Link undaakkunnu, oru minute vare edukkam...', reply_to_message_id=cmd_mid)
    except Exception:
        traceback.print_exc()
    if note is None:
        note = await bot.send_message(chat, '⏳ Link undaakkunnu...', reply_to_message_id=cmd_mid)
    try:
        m = await bot.get_messages(chat, mid)
        media = m.document or m.video or m.audio
        if not media:
            raise RuntimeError('Reply cheytha message-il file illa')
        name, size = getattr(media, 'file_name', None) or 'file', media.file_size or 0
        async with UB_LOCK:
            ub = await ub_start()
            try:
                await ub.get_chat(chat)
            except Exception:
                async for _ in ub.get_dialogs(limit=200):
                    pass
            url, alt = None, None
            if await reaper_alive():
                try:
                    hits = await ask_link_bot(ub, REAPER, chat, mid, LINK_RE, 90)
                    url = next((h for h in hits if 'dl=1' in h), hits[0]) if hits else None
                except Exception:
                    traceback.print_exc()
            if not url:
                hits = await ask_link_bot(ub, V5BOT, chat, mid, V5_RE, 90)
                fast = [h for h in hits if 'workers.dev' in h]
                slow = [h for h in hits if 'workers.dev' not in h]
                if fast or slow:
                    url = (fast or slow)[0]
                    alt = slow[0] if fast and slow else None
        if not url:
            raise RuntimeError('Link bots reply cheythilla')
        async with ClientSession(timeout=ClientTimeout(total=30)) as s:
            async with s.post(LINK_API, json={'url': url, 'alt': alt, 'name': name, 'size': size},
                              headers={'X-Key': cfg['link_key']}) as r:
                j = await r.json()
        txt = f'✅ <b>{html.escape(name)}</b>\n💾 {human(size)}\n⏳ 24 manikkoor valid\n\n⬇️ {j["page"]}'
        try:
            # sent by the userbot (a person) so the relay bot copies it to the user's DM
            # userbot is in SK4MV's ADMINS, so editing the loading message is relayed to the user as an edit
            if note.from_user and note.from_user.id == cfg.get('userbot_id'):
                await note.edit_text(txt, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
            else:
                await ub.send_message(chat, txt, parse_mode=ParseMode.HTML, reply_to_message_id=cmd_mid,
                                      disable_web_page_preview=True)
        except Exception:
            traceback.print_exc()
            from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton
            await note.edit_text(txt, parse_mode=ParseMode.HTML, disable_web_page_preview=True,
                                 reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton('⬇️ Download', url=j['page'])]]))
    except Exception as e:
        traceback.print_exc()
        try:
            await note.edit_text(f'⚠️ Link undaakkan pattiyilla: {e}', parse_mode=ParseMode.DISABLED)
        except Exception:
            pass


async def link_route(req):
    if not authed(req):
        return web.json_response({'ok': False}, status=403)
    d = await req.json()
    asyncio.create_task(do_link(d))
    return web.json_response({'ok': True})

async def tracks(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    b = await req.json()
    try:
        if b.get('url'):
            return web.json_response({'ok': True, **(await probe_url(b['url']))})
        c = await get_client()
        try:
            r_ = await probe_av(c, b['chat_id'], int(b['message_id']))
        except FloodWait:
            raise
        except Exception:
            traceback.print_exc()
            await asyncio.sleep(2)
            r_ = await probe_av(c, b['chat_id'], int(b['message_id']))
        return web.json_response({'ok': True, **r_})
    except Exception as e:
        traceback.print_exc()
        return web.json_response({'ok': False, 'error': str(e)}, status=500)



# ---- /usage (additive): self-metered network use of eth0, per UTC month (InstaBox's billing month) ----
NETF = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'netuse.json')

def _net_now():
    for line in open('/proc/net/dev'):
        if line.strip().startswith('eth0:'):
            v = line.split(':', 1)[1].split()
            return int(v[0]), int(v[8])
    return 0, 0

def _boot_id():
    try:
        return open('/proc/sys/kernel/random/boot_id').read().strip()
    except Exception:
        return ''

def net_tick():
    rx, tx = _net_now()
    boot, month = _boot_id(), time.strftime('%Y-%m', time.gmtime())
    try:
        d = json.load(open(NETF))
    except Exception:
        d = {'since': time.strftime('%Y-%m-%d', time.gmtime()), 'months': {}, 'boot': boot, 'rx': rx, 'tx': tx}
    if d.get('boot') != boot or rx < d.get('rx', 0) or tx < d.get('tx', 0):
        d['rx'], d['tx'] = 0, 0  # counters restarted with the machine
    m = d['months'].setdefault(month, {'rx': 0, 'tx': 0})
    m['rx'] += rx - d['rx']
    m['tx'] += tx - d['tx']
    d['boot'], d['rx'], d['tx'] = boot, rx, tx
    tmp = NETF + '.tmp'
    json.dump(d, open(tmp, 'w'))
    os.replace(tmp, NETF)
    return d, month, rx, tx

async def netmon():
    while True:
        try:
            net_tick()
        except Exception:
            traceback.print_exc()
        await asyncio.sleep(60)

async def usage_route(req):
    if not authed(req):
        return web.json_response({'error': 'forbidden'}, status=403)
    d, month, rx, tx = net_tick()
    m = d['months'][month]
    return web.json_response({'ok': True, 'month': month, 'since': d.get('since'), 'tx': m['tx'], 'rx': m['rx'],
                              'boot_tx': tx, 'boot_rx': rx, 'uptime': float(open('/proc/uptime').read().split()[0])})


async def main():
    app = web.Application(client_max_size=4 * 1024 * 1024)
    app.add_routes([web.get('/health', health), web.post('/setup', setup), web.post('/job', job), web.get('/status', status), web.post('/probe', probe), web.post('/cancel', cancel_route), web.post('/clearq', clearq_route), web.post('/tracks', tracks), web.post('/channel', channel), web.get('/ulogin', ulogin_page), web.get('/login/{k}', ulogin_page), web.post('/link', link_route), web.get('/usage', usage_route), web.post('/ulogin/{step}', ulogin_step)])
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, '0.0.0.0', 8080).start()
    await web.TCPSite(runner, '0.0.0.0', 8081).start()
    for f in os.listdir(TMP):  # leftovers from a stopped run
        try:
            os.remove(os.path.join(TMP, f))
        except OSError:
            pass
    for f in sorted(os.listdir(JOBS), key=lambda f: os.path.getmtime(os.path.join(JOBS, f))):
        try:
            j = json.load(open(os.path.join(JOBS, f)))
            if j.get('job_id'):
                seen[j['job_id']] = time.time()
            await jobs.put(j)
        except Exception:
            pass
    asyncio.create_task(job_loop())
    asyncio.create_task(keep_awake())
    asyncio.create_task(sysmon())
    asyncio.create_task(netmon())
    try:
        await get_client()
    except Exception as e:
        print('client not started:', e)
    await asyncio.Event().wait()


async def oneshot(path):
    """GitHub Actions: run one job from a JSON file, then exit (no HTTP server, no wake flag)."""
    job = json.load(open(path))
    asyncio.create_task(sysmon())
    await jobs.put(job)
    loop = asyncio.create_task(job_loop())
    while True:
        await asyncio.sleep(1)
        if jobs.empty() and not state['busy']:
            break
    loop.cancel()
    try:
        if client:
            await client.stop()
    except Exception:
        pass


if RUNNER:
    asyncio.run(oneshot(os.environ['RB_ONESHOT']))
else:
    asyncio.run(main())
