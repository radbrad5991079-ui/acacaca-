import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import OBSWebSocket from 'obs-websocket-js';

const execFileAsync = promisify(execFile);

// ============================================================
// HARDCODED STREAM KEYS (56 keys)
// Note: Repository ko PRIVATE rakhein taake keys safe rahein.
// ============================================================
const STREAM_KEYS = {
    '1'    : '15254238731883_15281627925099_najspfkgne',
    '1.1'  : '15254260751979_15281671637611_2plrcfqzze',
    '1.2'  : '15254285524587_15281717840491_7e6qdknzsu',
    '1.3'  : '16983200374379_18360218880619_efmw4fchxm',
    '1.4'  : '16983242579563_18360288741995_t2kh2jvcym',
    '1.5'  : '16983247822443_18360297982571_3zs5ml7gua',
    '1.6'  : '16983254834795_18360310237803_xrz3pf4uea',
    '1.7'  : '16983259553387_18360317971051_6khoe5efge',
    '1.8'  : '16983264468587_18360327342699_wsn7zgr7ee',
    '1.9'  : '16983269514859_18360335075947_363qzjlbte',
    '1.10' : '16983277641323_18360347921003_rpf6hkqpdm',
    '1.11' : '16983286554219_18360360503915_lrqraxbz3y',
    '2'    : '15254299352683_15281743071851_7dvz3h5d7q',
    '2.1'  : '15254308986475_15281761618539_3xca7oij3u',
    '2.2'  : '15254328122987_15281795566187_zjqa6bqzoq',
    '3'    : '15254341885547_15281821059691_hhlpb5vicy',
    '3.1'  : '15254357089899_15281848322667_sxeexgvzl4',
    '3.2'  : '15254367510123_15281868180075_pc4jrytfgm',
    '3.3'  : '17485986405995_19233134873195_iw63xjblny',
    '3.4'  : '17485996039787_19233150929515_d3yeoweuam',
    '3.5'  : '17486002789995_19233161611883_mbg22slybe',
    '3.6'  : '17486007770731_19233169934955_teme2zt4fm',
    '4'    : '15255022345835_15283095800427_vwrupxzstm',
    '4.1'  : '15255038074475_15283122080363_ai5qqp2we4',
    '4.2'  : '15255045480043_15283135842923_tldl4bhmii',
    '4.3'  : '15255208599147_15283449629291_abltofuc7m',
    '4.4'  : '15255217708651_15283466603115_bojrrqtlmu',
    '4.5'  : '15255227670123_15283486263915_jpntt54mve',
    '5'    : '17135767461483_18625099401835_4gpytlxk4a',
    '5.1'  : '15273713933931_15317494860395_avj47smmim',
    '5.2'  : '15273722257003_15317510195819_6edjluvdqi',
    '5.3'  : '15273739624043_15317541653099_ii4bxpvabe',
    '5.4'  : '15273750175339_15317561707115_csel26ku5a',
    '5.5'  : '15273760071275_15317579467371_cnewcj54me',
    '5.6'  : '15273767935595_15317595851371_3q43tk7tvm',
    '5.7'  : '15273778683499_15317616560747_4piekvs4wu',
    's1.1' : '14204232736303_14846150314543_37jq4ryehq',
    's1.2' : '14204288179759_14846247373359_tnsknmapva',
    's1.3' : '14204319768111_14846302489135_sr4ht4ccwq',
    's1.4' : '14204331957807_14846326147631_dji2acqcze',
    's1.5' : '14204346572335_14846351641135_7gvns4o5ue',
    's1.6' : '14204361252399_14846376479279_cjajhf4d3y',
    's1.7' : '14204370492975_14846393649711_6fduhdqite',
    's1.8' : '14204395527727_14846438017583_s2jlti7lsm',
    's1.9' : '14204411387439_14846464887343_f5lxgcqj5y',
    's1.10': '14204424691247_14846487562799_xmbvntt6wa',
    's2.1' : '14204490948143_14846603495983_kzevn36tii',
    's2.2' : '14204506742319_14846634494511_ta2rxyg2oy',
    's2.3' : '14204523322927_14846661233199_foqb3q7zb4',
    's2.4' : '14204540034607_14846689085999_gjejdie4uy',
    's2.5' : '14204555304495_14846715497007_zdanghuxzu',
    's2.6' : '14204565200431_14846734371375_ap3bqpabpu',
    's2.7' : '14204577259055_14846756194863_3ecad2535u',
    's2.8' : '14204592528943_14846785227311_4hjl46y62e',
    's2.9' : '14204602621487_14846802594351_ilnp6lxekq',
    's2.10': '14206184136239_14849618610735_ihnbx7hkoi'
};

// ============================================================
// CONFIG (Environment variables from GitHub Actions)
// ============================================================
const DEFAULT_UA =
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

const KEY_ID = (process.env.KEY_ID || process.argv[2] || '').trim();
const RAW_URLS = (process.env.STREAM_URLS || process.env.URL || process.argv[3] || '').trim();
const RTMP_BASE = (process.env.RTMP_BASE || 'rtmp://ovsu.okcdn.ru/input/').replace(/\/?$/, '/');
const CUSTOM_REFERER = (process.env.REFERER || '').trim();
const MODE = (process.env.MODE || 'auto').toLowerCase(); // auto | direct | sniff
const DURATION_MINUTES = Number(process.env.DURATION_MINUTES || '300');

const OBS_WS_URL = process.env.OBS_WS_URL || 'ws://127.0.0.1:4455';
const OBS_WS_PASSWORD = process.env.OBS_WS_PASSWORD || '';
const SCENE_NAME = process.env.OBS_SCENE || 'LiveScene';
const INPUT_NAME = process.env.OBS_INPUT || 'LiveStreamSource';

const WATCHDOG_INTERVAL_MS = 10_000;
const STARTUP_GRACE_MS = 25_000;
const MAX_DEAD_STRIKES = 1; // Failover immediately on first unhealthy strike

const streamKey = STREAM_KEYS[KEY_ID];
if (!streamKey) {
    console.error(`[FATAL] Invalid KEY_ID: "${KEY_ID}". Valid keys: ${Object.keys(STREAM_KEYS).join(', ')}`);
    process.exit(1);
}

const sourceUrls = RAW_URLS.split(/[\n,]+/)
    .map((u) => u.trim())
    .filter(Boolean);

if (sourceUrls.length === 0) {
    console.error('[FATAL] STREAM_URLS / URL is empty.');
    process.exit(1);
}

const stopAt = Date.now() + Math.max(1, DURATION_MINUTES) * 60_000;
const obs = new OBSWebSocket();

let currentIndex = 0;
let watchdogTimer = null;
let shuttingDown = false;
let failoverInProgress = false;

function log(tag, msg) {
    console.log(`[${new Date().toISOString()}] [${tag}] ${msg}`);
}

function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

function isDirectStreamUrl(url) {
    return /^(rtmps?:\/\/)/i.test(url) || /\.(m3u8|mpd|mp4|flv|ts)(\?|$)/i.test(url);
}

function buildOrigin(ref) {
    try {
        return new URL(ref).origin;
    } catch {
        return '';
    }
}

function buildFfmpegOptions(headers) {
    const parts = [];
    const headerLines = Object.entries(headers || {})
        .filter(([, v]) => Boolean(v))
        .map(([k, v]) => `${k}: ${v}`);
    if (headerLines.length > 0) {
        parts.push(`headers=${headerLines.join('\\r\\n')}\\r\\n`);
    }
    if (headers?.['User-Agent']) {
        parts.push(`user_agent=${headers['User-Agent']}`);
    }
    return parts.join(' ');
}

// ============================================================
// TIER 1: Native fetch() probe (no browser, zero bloat)
// ============================================================
async function probeDirectUrl(url, headers) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 12_000);
    try {
        const res = await fetch(url, {
            method: 'GET',
            headers: {
                'User-Agent': headers['User-Agent'] || DEFAULT_UA,
                Accept: '*/*',
                ...(headers.Referer ? { Referer: headers.Referer } : {}),
                ...(headers.Origin ? { Origin: headers.Origin } : {}),
                Range: 'bytes=0-1024',
            },
            redirect: 'follow',
            signal: controller.signal,
        });
        if (res.ok || res.status === 206) {
            return { ok: true, status: res.status, finalUrl: res.url || url };
        }
        log('PROBE', `HTTP ${res.status} for ${url}`);
        return { ok: false, status: res.status };
    } catch (err) {
        log('PROBE', `Fetch failed for ${url}: ${err.message}`);
        return { ok: false, error: err.message };
    } finally {
        clearTimeout(timer);
    }
}

// ============================================================
// TIER 2: yt-dlp / streamlink CLI resolver
// ============================================================
async function resolveWithYtDlp(url, referer) {
    const args = ['-g', '--no-warnings', '-f', 'best[protocol^=http]/best'];
    if (referer) args.push('--referer', referer);
    args.push(url);
    try {
        const { stdout } = await execFileAsync('yt-dlp', args, { timeout: 25_000 });
        const streamUrl = stdout.trim().split('\n')[0]?.trim();
        if (streamUrl && /^https?:\/\//i.test(streamUrl)) {
            log('RESOLVE', 'yt-dlp matched stream URL.');
            return streamUrl;
        }
    } catch {
        // Fallback to streamlink
    }
    return null;
}

async function resolveWithStreamlink(url, referer) {
    const args = ['--stream-url', '--http-header', `User-Agent=${DEFAULT_UA}`];
    if (referer) args.push('--http-header', `Referer=${referer}`);
    args.push(url, 'best');
    try {
        const { stdout } = await execFileAsync('streamlink', args, { timeout: 25_000 });
        const streamUrl = stdout.trim().split('\n').pop()?.trim();
        if (streamUrl && /^https?:\/\//i.test(streamUrl)) {
            log('RESOLVE', 'streamlink matched stream URL.');
            return streamUrl;
        }
    } catch {
        // Fallback to Playwright sniffer
    }
    return null;
}

// ============================================================
// TIER 3: On-demand Playwright network sniffer
// Opens Chromium ONLY to grab live .m3u8/.mpd + headers,
// then closes immediately so OBS gets full CPU & RAM.
// ============================================================
async function sniffWithPlaywright(pageUrl, initialReferer) {
    let playwright;
    try {
        playwright = await import('playwright');
    } catch {
        log('SNIFF', 'Playwright not installed; skipping browser sniff.');
        return null;
    }

    log('SNIFF', `Launching headless Chromium to sniff: ${pageUrl}`);
    const browser = await playwright.chromium.launch({
        headless: true,
        args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--mute-audio'],
    });

    try {
        const context = await browser.newContext({
            userAgent: DEFAULT_UA,
            extraHTTPHeaders: initialReferer ? { Referer: initialReferer } : undefined,
        });
        const page = await context.newPage();

        let captured = null;
        const capturePromise = new Promise((resolve) => {
            const timeout = setTimeout(() => resolve(null), 28_000);

            page.on('request', (req) => {
                const reqUrl = req.url();
                if (!captured && /\.(m3u8|mpd)(\?|$)/i.test(reqUrl)) {
                    const reqHeaders = req.headers();
                    captured = {
                        streamUrl: reqUrl,
                        headers: {
                            'User-Agent': reqHeaders['user-agent'] || DEFAULT_UA,
                            Referer: reqHeaders['referer'] || initialReferer || pageUrl,
                            Origin: reqHeaders['origin'] || buildOrigin(reqHeaders['referer'] || pageUrl),
                            Cookie: reqHeaders['cookie'] || '',
                        },
                    };
                    clearTimeout(timeout);
                    resolve(captured);
                }
            });
        });

        await page.goto(pageUrl, { waitUntil: 'domcontentloaded', timeout: 25_000 }).catch(() => {});

        const maybeResult = await Promise.race([
            capturePromise,
            sleep(4_000).then(() => null),
        ]);

        if (!maybeResult && !captured) {
            await page.mouse.click(640, 360).catch(() => {});
        }

        const result = maybeResult || (await capturePromise);
        if (result) {
            log('SNIFF', 'Captured stream manifest. Closing browser immediately.');
        } else {
            log('SNIFF', 'No .m3u8/.mpd detected within timeout.');
        }
        return result;
    } finally {
        await browser.close().catch(() => {});
    }
}

// ============================================================
// Unified URL Resolver
// ============================================================
async function resolveSource(rawUrl) {
    const baseHeaders = {
        'User-Agent': DEFAULT_UA,
        ...(CUSTOM_REFERER ? { Referer: CUSTOM_REFERER, Origin: buildOrigin(CUSTOM_REFERER) } : {}),
    };

    if (/^rtmps?:\/\//i.test(rawUrl)) {
        return { streamUrl: rawUrl, headers: baseHeaders };
    }

    if (MODE === 'direct' || (MODE === 'auto' && isDirectStreamUrl(rawUrl))) {
        if (!baseHeaders.Referer) {
            const origin = buildOrigin(rawUrl);
            if (origin) {
                baseHeaders.Referer = `${origin}/`;
                baseHeaders.Origin = origin;
            }
        }
        const probe = await probeDirectUrl(rawUrl, baseHeaders);
        if (probe.ok) {
            log('RESOLVE', `Direct URL alive (HTTP ${probe.status}).`);
            return { streamUrl: probe.finalUrl || rawUrl, headers: baseHeaders };
        }
        if (MODE === 'direct') return null;
    }

    if (MODE === 'auto') {
        const ytdlpUrl = await resolveWithYtDlp(rawUrl, CUSTOM_REFERER || rawUrl);
        if (ytdlpUrl) {
            return {
                streamUrl: ytdlpUrl,
                headers: {
                    'User-Agent': DEFAULT_UA,
                    Referer: CUSTOM_REFERER || rawUrl,
                    Origin: buildOrigin(CUSTOM_REFERER || rawUrl),
                },
            };
        }

        const slUrl = await resolveWithStreamlink(rawUrl, CUSTOM_REFERER || rawUrl);
        if (slUrl) {
            return {
                streamUrl: slUrl,
                headers: {
                    'User-Agent': DEFAULT_UA,
                    Referer: CUSTOM_REFERER || rawUrl,
                    Origin: buildOrigin(CUSTOM_REFERER || rawUrl),
                },
            };
        }
    }

    if (MODE === 'auto' || MODE === 'sniff') {
        const sniffed = await sniffWithPlaywright(rawUrl, CUSTOM_REFERER);
        if (sniffed) return sniffed;
    }

    return null;
}

// ============================================================
// OBS WebSocket v5 Helpers
// ============================================================
async function connectObsWithRetry(maxAttempts = 20) {
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        try {
            await obs.connect(OBS_WS_URL, OBS_WS_PASSWORD || undefined);
            log('OBS', `Connected to OBS WebSocket (${OBS_WS_URL})`);
            return;
        } catch (err) {
            log('OBS', `Waiting for OBS WebSocket (${attempt}/${maxAttempts}): ${err.message}`);
            await sleep(2_000);
        }
    }
    throw new Error('Could not connect to OBS WebSocket.');
}

async function ensureSceneAndMediaInput(resolved) {
    const { scenes } = await obs.call('GetSceneList');
    const exists = scenes.some((s) => s.sceneName === SCENE_NAME);
    if (!exists) {
        await obs.call('CreateScene', { sceneName: SCENE_NAME });
        log('OBS', `Created scene "${SCENE_NAME}".`);
    }
    await obs.call('SetCurrentProgramScene', { sceneName: SCENE_NAME });

    const inputSettings = {
        is_local_file: false,
        input: resolved.streamUrl,
        reconnect_delay_sec: 3,
        buffering_mb: 4,
        restart_on_activate: true,
        hw_decode: false,
        clear_on_media_end: false,
        ffmpeg_options: buildFfmpegOptions(resolved.headers),
    };

    const { inputs } = await obs.call('GetInputList');
    const inputExists = inputs.some((i) => i.inputName === INPUT_NAME);

    if (!inputExists) {
        await obs.call('CreateInput', {
            sceneName: SCENE_NAME,
            inputName: INPUT_NAME,
            inputKind: 'ffmpeg_source',
            inputSettings,
            sceneItemEnabled: true,
        });
        log('OBS', `Created Media Source "${INPUT_NAME}".`);
    } else {
        await obs.call('SetInputSettings', {
            inputName: INPUT_NAME,
            inputSettings,
            overlay: true,
        });
        await obs.call('TriggerMediaInputAction', {
            inputName: INPUT_NAME,
            mediaAction: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_RESTART',
        }).catch(() => {});
        log('OBS', `Updated Media Source "${INPUT_NAME}".`);
    }

    // Fit Media Source cleanly to 1280x720 canvas
    try {
        const { sceneItemId } = await obs.call('GetSceneItemId', {
            sceneName: SCENE_NAME,
            sourceName: INPUT_NAME,
        });
        await obs.call('SetSceneItemTransform', {
            sceneName: SCENE_NAME,
            sceneItemId,
            sceneItemTransform: {
                positionX: 0,
                positionY: 0,
                boundsType: 'OBS_BOUNDS_SCALE_INNER',
                boundsWidth: 1280,
                boundsHeight: 720,
                alignment: 5,
            },
        });
    } catch {
        // Non-fatal if transform is already set
    }
}

async function configureAndStartStream() {
    await obs.call('SetStreamServiceSettings', {
        streamServiceType: 'rtmp_custom',
        streamServiceSettings: {
            server: RTMP_BASE,
            key: streamKey,
            use_auth: false,
        },
    });
    log('OBS', `Configured RTMP target -> ${RTMP_BASE} (KEY_ID=${KEY_ID})`);

    const status = await obs.call('GetStreamStatus');
    if (!status.outputActive) {
        await obs.call('StartStream');
        log('OBS', 'StartStream command sent!');
    }
}

async function switchToNextWorkingSource() {
    if (shuttingDown || failoverInProgress) return;
    failoverInProgress = true;

    try {
        let attempts = 0;
        while (!shuttingDown && Date.now() < stopAt) {
            currentIndex = (currentIndex + 1) % sourceUrls.length;
            const nextUrl = sourceUrls[currentIndex];
            attempts += 1;

            log('FAILOVER', `Resolving source ${currentIndex + 1}/${sourceUrls.length}: ${nextUrl}`);
            const resolved = await resolveSource(nextUrl);
            if (!resolved) {
                log('FAILOVER', `Could not resolve ${nextUrl}.`);
                if (attempts >= sourceUrls.length) {
                    await sleep(5_000);
                    attempts = 0;
                }
                continue;
            }

            await ensureSceneAndMediaInput(resolved);
            await configureAndStartStream();
            log('FAILOVER', `Switched OBS to source ${currentIndex + 1}/${sourceUrls.length}.`);
            return;
        }
    } finally {
        failoverInProgress = false;
    }
}

// ============================================================
// Fast Watchdog (deadStrikes >= 1)
// ============================================================
function startWatchdog() {
    const startedAt = Date.now();
    let lastBytes = -1;
    let deadStrikes = 0;

    if (watchdogTimer) clearInterval(watchdogTimer);

    watchdogTimer = setInterval(async () => {
        if (shuttingDown || failoverInProgress) return;

        if (Date.now() >= stopAt) {
            log('WATCHDOG', 'Duration limit reached. Stopping OBS stream cleanly.');
            await shutdown('DURATION_LIMIT');
            return;
        }

        if (Date.now() - startedAt < STARTUP_GRACE_MS) return;

        try {
            const status = await obs.call('GetStreamStatus');
            const bytes = Number(status.outputBytes || 0);
            const active = Boolean(status.outputActive);

            const unhealthy = !active || (lastBytes >= 0 && bytes <= lastBytes);
            lastBytes = bytes;

            if (unhealthy) {
                deadStrikes += 1;
                log(
                    'WATCHDOG',
                    `Unhealthy stream (active=${active}, bytes=${bytes}, strike=${deadStrikes}/${MAX_DEAD_STRIKES}).`
                );
                if (deadStrikes >= MAX_DEAD_STRIKES) {
                    deadStrikes = 0;
                    lastBytes = -1;
                    await switchToNextWorkingSource();
                }
            } else {
                deadStrikes = 0;
                const mb = (bytes / (1024 * 1024)).toFixed(1);
                log('WATCHDOG', `Live OK | Sent: ${mb} MB | Skipped: ${status.outputSkippedFrames || 0}`);
            }
        } catch (err) {
            log('WATCHDOG', `OBS status error: ${err.message}`);
        }
    }, WATCHDOG_INTERVAL_MS);
}

async function shutdown(reason) {
    if (shuttingDown) return;
    shuttingDown = true;
    log('EXIT', `Shutting down (${reason})...`);
    if (watchdogTimer) {
        clearInterval(watchdogTimer);
        watchdogTimer = null;
    }
    try {
        await obs.call('StopStream');
    } catch {
        // Ignore if already stopped
    }
    try {
        await obs.disconnect();
    } catch {
        // Ignore
    }
    process.exit(0);
}

// ============================================================
// Main Entry
// ============================================================
async function main() {
    log('INIT', `OBS Broadcaster | KEY_ID=${KEY_ID} | Sources=${sourceUrls.length} | MODE=${MODE} | Duration=${DURATION_MINUTES}m`);

    await connectObsWithRetry();

    // Resolve first working source
    let resolved = null;
    for (let i = 0; i < sourceUrls.length; i++) {
        currentIndex = i;
        const url = sourceUrls[i];
        log('LOOP', `Trying source ${i + 1}/${sourceUrls.length}: ${url}`);
        resolved = await resolveSource(url);
        if (resolved) break;
    }

    if (!resolved) {
        throw new Error('No source URL could be resolved on startup.');
    }

    await ensureSceneAndMediaInput(resolved);
    await configureAndStartStream();
    startWatchdog();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch(async (err) => {
    console.error('[FATAL]', err.message || err);
    await shutdown('FATAL');
});
