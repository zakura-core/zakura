//! One session per pair. The proposer assigns each parity index to one relay.
//! Each relay checks its proof before writing it to the remaining subscribers.
use super::*;
use futures::{
    future::{join_all, BoxFuture},
    stream::{FuturesUnordered, StreamExt},
    FutureExt,
};
use tokio::sync::mpsc;
use zakura_quic::{
    Acceptor, Admit, Conn, IncomingInfo, NodeAddr, NodeSecretKey, QuicBindConfig, QuicEndpoint,
    RecvStream, SendStream,
};

struct Listener(mpsc::Sender<Conn>);
impl Acceptor for Listener {
    fn admit(&self, _: &IncomingInfo) -> Admit {
        Admit::Accept
    }
    fn alpns(&self) -> Vec<Vec<u8>> {
        vec![VERSION.to_vec()]
    }
    fn handle(&self, c: Conn) -> BoxFuture<'static, ()> {
        let tx = self.0.clone();
        Box::pin(async move {
            tx.send(c.clone()).await.unwrap();
            let _ = c.closed().await;
        })
    }
}
struct Mesh {
    endpoints: Vec<QuicEndpoint>,
    links: Vec<Vec<Option<Conn>>>,
}
impl Mesh {
    async fn new(n: usize) -> Self {
        assert!((2..=80).contains(&n));
        let mut endpoints = vec![];
        let mut listeners = vec![];
        for i in 0..n {
            let bind = QuicBindConfig {
                addrs: vec![([127, 0, 0, 1], 40000 + u16::try_from(i).unwrap()).into()],
                max_bidi_streams: 64,
                max_connections: 80,
                dial_reserve: 0,
                max_inbound_connections: None,
                max_closing_connections: 80,
            };
            let mut config =
                crate::zakura::ZakuraLocalLimits::from_config(&crate::Config::default())
                    .quic
                    .clone();
            config.initial_window_bytes = Some(2 << 20);
            // Direct QUIC sessions bypass the handler that raises the handshake window.
            config.receive_window_bytes = Some(setting("PARITY_WINDOW_MIB", 32u32) << 20);
            config.stream_receive_window_bytes = 256 << 20;
            config.send_window_bytes = 352 << 20;
            config.unsent_low_watermark_bytes = Some(2 << 20);
            config.recv_buffer_bytes = 32 << 20;
            let ep = QuicEndpoint::bind(NodeSecretKey::generate(), &bind, &config).unwrap();
            let (tx, rx) = mpsc::channel(8);
            ep.serve(Listener(tx)).unwrap();
            listeners.push(rx);
            endpoints.push(ep);
        }
        let mut links = vec![vec![None; n]; n];
        for i in 0..n {
            // Each listener gets one dial in this round, so the pairing is unambiguous.
            let dial = endpoints[i + 1..].iter().map(|peer| {
                let addr = NodeAddr::with_addrs(peer.local_id(), peer.local_addrs());
                let ep = &endpoints[i];
                async move { ep.connect(addr, &[VERSION]).await.unwrap() }
            });
            for (j, conn) in (i + 1..n).zip(join_all(dial).await) {
                links[i][j] = Some(conn);
                links[j][i] = Some(listeners[j].recv().await.unwrap());
            }
        }
        Self { endpoints, links }
    }
}

pub(super) const BATCH: usize = 8;
pub(super) type Packet = Arc<[u8]>;
async fn writer(mut send: SendStream, mut rx: mpsc::Receiver<Packet>) {
    let mut packets = Vec::with_capacity(BATCH);
    let mut frame = Vec::with_capacity(68000);
    while rx.recv_many(&mut packets, BATCH).await > 0 {
        frame.clear();
        frame.push(u8::try_from(packets.len()).unwrap());
        for packet in packets.drain(..) {
            frame.extend_from_slice(&packet);
        }
        send.write_all(&frame).await.unwrap();
    }
    send.write_all(&[0]).await.unwrap();
    send.finish().unwrap();
}
async fn reader(
    mut recv: RecvStream,
    r: usize,
    supplier: usize,
    tx: mpsc::Sender<(usize, Packet)>,
) {
    let size = 4 + WIDTH + usize::try_from(r.ilog2()).unwrap() * 32;
    loop {
        let mut count = [0];
        recv.read_exact(&mut count).await.unwrap();
        if count[0] == 0 {
            break;
        }
        assert!(usize::from(count[0]) <= BATCH);
        let mut frame = vec![0; size * usize::from(count[0])];
        recv.read_exact(&mut frame).await.unwrap();
        for x in frame.chunks_exact(size) {
            tx.send((supplier, Arc::from(x))).await.unwrap();
        }
    }
}
fn packet(x: &Stripe, s: usize, i: usize) -> Packet {
    let mut p = Vec::with_capacity(8420);
    p.extend_from_slice(&u16::try_from(s).unwrap().to_le_bytes());
    p.push(u8::try_from(i).unwrap());
    p.push(0);
    p.extend_from_slice(&x.parity[i]);
    p.extend(x.proof(i));
    p.into()
}
async fn propose(links: &[Option<Conn>], meta: &[u8], stripes: &[Stripe], immediate: bool) {
    let mut requests = FuturesUnordered::new();
    let mut queues = vec![];
    let mut writes = vec![];
    let key = digest(3, &[meta]);
    for (peer, c) in links.iter().flatten().enumerate() {
        let (mut send, mut recv) = c.open_bi().await.unwrap();
        send.write_all(&key).await.unwrap();
        send.write_all(&u32::try_from(meta.len()).unwrap().to_le_bytes())
            .await
            .unwrap();
        send.write_all(meta).await.unwrap();
        let n = stripes.len();
        requests.push(tokio::spawn(async move {
            let mut need = vec![0; n];
            recv.read_exact(&mut need).await.unwrap();
            (peer, need)
        }));
        let (tx, rx) = mpsc::channel(BATCH);
        queues.push(tx);
        writes.push(tokio::spawn(writer(send, rx)));
    }
    let r = stripes[0].parity.len();
    let mut routes = routing::Routes::new(links, r);
    let mut depths = vec![None; queues.len()];
    let mut maximum = vec![0u8; stripes.len()];
    let percent = setting("PARITY_SUPPLY", setting("PARITY_EXTRA", 25usize));
    let mut sent = vec![0usize; stripes.len()];
    let mut used = vec![0u128; stripes.len()];
    let mut depth = vec![usize::from(immediate); stripes.len()];
    loop {
        let mut changed = false;
        while let Some(Some(report)) = requests.next().now_or_never() {
            let (peer, need) = report.unwrap();
            depths[peer] = Some(routing::depth(&need, r, setting("PARITY_EXTRA", 25usize)));
            depth = routing::update(&mut maximum, &sent, need, r, percent, immediate);
            changed = true;
        }
        let mut progress = false;
        for s in 0..stripes.len() {
            if sent[s] < depth[s] {
                let j = routes.pick(s, sent[s], &mut used[s], &depths);
                queues[j]
                    .send(packet(&stripes[s], s, sent[s]))
                    .await
                    .unwrap();
                sent[s] += 1;
                progress = true;
            }
        }
        if !progress && !changed {
            let Some(report) = requests.next().await else {
                break;
            };
            let (peer, need) = report.unwrap();
            depths[peer] = Some(routing::depth(&need, r, setting("PARITY_EXTRA", 25usize)));
            depth = routing::update(&mut maximum, &sent, need, r, percent, immediate);
        }
    }
    println!("SEEDS count={}", sent.iter().sum::<usize>());
    drop(queues);
    for t in writes {
        t.await.unwrap();
    }
}

fn check(p: &Packet, roots: &[Roots], r: usize) -> (usize, usize) {
    let s = usize::from(u16::from_le_bytes([p[0], p[1]]));
    let i = usize::from(p[2]);
    assert!(s < roots.len() && verify(s, i, r, &p[4..4 + WIDTH], &p[4 + WIDTH..], roots[s].1));
    (s, i)
}

// This replay checks a preconfigured commitment in place of header validation.
type Requests = Vec<Option<tokio::task::JoinHandle<(SendStream, RecvStream)>>>;
fn request(links: &[Option<Conn>], key: Digest, early: bool) -> Requests {
    links
        .iter()
        .skip(1)
        .map(|c| {
            c.clone().map(|c| {
                tokio::spawn(async move {
                    let (mut send, recv) = c.open_bi().await.unwrap();
                    let mut request = key.to_vec();
                    request.push(u8::from(early));
                    send.write_all(&request).await.unwrap();
                    (send, recv)
                })
            })
        })
        .collect()
}

async fn distribute(
    links: Vec<Option<Conn>>,
    seed: RecvStream,
    completed: tokio::sync::broadcast::Receiver<usize>,
    key: Digest,
    requests: Requests,
    grants: tokio::sync::watch::Receiver<Arc<[u8]>>,
    roots: Arc<Vec<Roots>>,
    r: usize,
    tx: mpsc::Sender<(usize, Packet)>,
) {
    let mut peers = vec![];
    let mut scheduler = rank::Scheduler::default();
    let wave = setting("PARITY_WAVE", rank::FIRST);
    assert!(wave > 0);
    let mut tasks = vec![];
    let omit = setting("PARITY_DROP", 0) == 1;
    for (at, (c, request)) in links.into_iter().skip(1).zip(requests).enumerate() {
        if let Some(c) = c {
            let (out, input) = mpsc::channel::<Packet>(roots.len() * r);
            let (peer, interest) = rank::Destination::new(c.clone(), out, roots.len());
            peers.push(peer);
            let (control, data) = request.unwrap().await.unwrap();
            tasks.push(tokio::spawn(relay::subscribe(
                control,
                data,
                grants.clone(),
                r,
                at,
                tx.clone(),
                completed.resubscribe(),
            )));
            let len = roots.len();
            tasks.push(tokio::spawn(async move {
                let (send, request) = c.accept_bi().await.unwrap();
                relay::serve(send, request, key, input, len, r, interest, omit && at == 0).await;
            }));
        }
    }
    let (input, mut rx) = mpsc::channel(128);
    tasks.push(tokio::spawn(reader(seed, r, 0, input)));
    while let Some((_, p)) = rx.recv().await {
        let (s, i) = check(&p, &roots, r);
        scheduler.enqueue(&peers, &p, s, i, wave).await;
        tx.send((0, p)).await.unwrap();
    }
    drop(peers);
    drop(tx);
    for t in tasks {
        t.await.unwrap();
    }
}

fn compute<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> tokio::sync::oneshot::Receiver<T> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    rayon::spawn(move || {
        let _ = tx.send(work());
    });
    rx
}

async fn hedge(
    c: Conn,
    key: Digest,
    masks: Vec<u128>,
    r: usize,
    tx: mpsc::Sender<(usize, Packet)>,
) {
    let (mut send, mut recv) = c.open_bi().await.unwrap();
    send.write_all(&key).await.unwrap();
    if masks.is_empty() {
        send.write_all(&[0]).await.unwrap();
    } else {
        send.write_all(&[1]).await.unwrap();
        let bytes: Vec<_> = masks.iter().flat_map(|mask| mask.to_le_bytes()).collect();
        send.write_all(&bytes).await.unwrap();
        let size = 4 + WIDTH + usize::try_from(r.ilog2()).unwrap() * 32;
        for (s, mask) in masks.into_iter().enumerate() {
            for i in 0..r {
                if mask & (1 << i) == 0 {
                    continue;
                }
                let mut p = vec![0; size];
                p[..2].copy_from_slice(&u16::try_from(s).unwrap().to_le_bytes());
                p[2] = u8::try_from(i).unwrap();
                p[3] = 1;
                recv.read_exact(&mut p[4..]).await.unwrap();
                tx.send((0, p.into())).await.unwrap();
            }
        }
        send.write_all(&[0]).await.unwrap();
    }
    send.finish().unwrap();
}

/// Include late deliveries. A seed owner may serve other receivers after
/// finishing locally. Direct rescue has its own independent budget.
fn account(
    early: bool,
    speculative: &mut usize,
    depth: &[u8],
    delivered: &mut [u128],
    outside: &mut usize,
    supplier: usize,
    p: &Packet,
) {
    if p[3] == 1 {
        return;
    }
    let s = usize::from(u16::from_le_bytes([p[0], p[1]]));
    let i = p[2];
    if i >= depth[s] {
        if supplier != 0 {
            assert!(early && i == 0 && delivered[s] == 0);
            delivered[s] |= 1;
            *speculative += 1;
            return;
        }
        *outside += 1;
        return;
    }
    let bit = 1u128 << i;
    assert_eq!(delivered[s] & bit, 0, "duplicate proactive delivery");
    delivered[s] |= bit;
}

enum Body {
    Whole(Vec<Arc<[u8]>>),
    Recovered(Vec<Vec<u8>>),
}
fn timed_recover(
    s: usize,
    src: Sources,
    shards: &[Option<Vec<u8>>],
    root: Roots,
    tracing: bool,
    start: Instant,
    round: u32,
    at: usize,
) -> Option<Sources> {
    let begin = tracing.then(|| start.elapsed());
    let result = recover(s, src, shards, root);
    if let Some(begin) = begin {
        println!(
            "DECODE {round} {at} {s} {} {} {}",
            begin.as_micros(),
            start.elapsed().as_micros(),
            result.is_some()
        );
    }
    result
}

async fn receive(
    links: Vec<Option<Conn>>,
    pool: Pool,
    key: Digest,
    cap: usize,
    start: Instant,
    at: usize,
    round: u32,
) -> Body {
    let (mut send, mut recv) = links[0].as_ref().unwrap().accept_bi().await.unwrap();
    let mut announced = [0; 32];
    recv.read_exact(&mut announced).await.unwrap();
    assert_eq!(announced, key);
    let header = start.elapsed();
    let early = setting("PARITY_PIPELINE", 1) == 1 && setting("PARITY_IMMEDIATE", 1) == 1;
    let pending = early.then(|| request(&links, key, true));
    let mut size = [0; 4];
    recv.read_exact(&mut size).await.unwrap();
    let len = usize::try_from(u32::from_le_bytes(size)).unwrap();
    assert!(len <= MAX_BYTES);
    let mut meta = vec![0; len];
    recv.read_exact(&mut meta).await.unwrap();
    let (layout, roots) = parse(&meta, key, cap).unwrap();
    let admitted = start.elapsed();
    let layout = Arc::new(layout);
    let roots = Arc::new(roots);
    let (tx, mut rx) = mpsc::channel(512);
    let mut repair = fallback::Repair::open(links[0].as_ref().unwrap(), key).await;
    let (cancel, completed) = tokio::sync::broadcast::channel(layout.stripes);
    let (publish, grants) = tokio::sync::watch::channel(Arc::<[u8]>::from([]));
    let (ready, wait) = tokio::sync::oneshot::channel();
    let owner_links = links.clone();
    let owner_roots = roots.clone();
    let owner_tx = tx.clone();
    let r = layout.r;
    let forwarding = tokio::spawn(async move {
        let requests = match pending {
            Some(req) => req,
            None => {
                wait.await.unwrap();
                request(&owner_links, key, false)
            }
        };
        distribute(
            owner_links,
            recv,
            completed,
            key,
            requests,
            grants,
            owner_roots,
            r,
            owner_tx,
        )
        .await;
    });
    let l = layout.clone();
    let hashes: Vec<_> = roots.iter().map(|x| x.0).collect();
    let (whole, mut local): (Option<Vec<Arc<[u8]>>>, Vec<_>) = compute(move || {
        if let Some(body) = l.complete(&pool, &hashes) {
            return (Some(body), vec![None; l.stripes]);
        }
        (
            None,
            (0..l.stripes)
                .into_par_iter()
                .map(|s| Some(l.local(s, &pool)))
                .collect(),
        )
    })
    .await
    .unwrap();
    let need: Vec<_> = local
        .iter()
        .map(|x| {
            u8::try_from(
                x.as_ref()
                    .map_or(0, |src| src.iter().filter(|v| v.is_none()).count()),
            )
            .unwrap()
        })
        .collect();
    let lookup = start.elapsed();
    let depth = routing::depth(&need, layout.r, setting("PARITY_EXTRA", 25usize));
    if !early {
        ready.send(()).unwrap();
    }
    publish
        .send(relay::subscribe_bytes(&depth, links.len() - 1))
        .unwrap();
    let weak = tx.downgrade();
    drop(tx);
    send.write_all(&need).await.unwrap();
    send.finish().unwrap();
    let mut arrivals = vec![0u64; links.len()];
    let cancelling = setting("PARITY_CANCEL", 1) == 1;
    let mut hedged = 0;
    let mut won = 0;
    let total = need.iter().copied().map(usize::from).sum::<usize>();
    let reserve = setting("PARITY_RESERVE", 0usize);
    let allowance = setting("PARITY_EXTRA", 25usize);
    let extra = setting("PARITY_SUPPLY", allowance);
    assert!(extra <= allowance && allowance + reserve <= 50);
    // Split proposer rescue credit among receivers. Even simultaneous
    // requests cannot exceed the fraction of the per-stripe maxima.
    let credit = total * reserve / (100 * (links.len() - 1));
    let proposer = links[0].as_ref().unwrap().clone();
    let routes = routing::Routes::new(&links[..1], layout.r);
    let mut rescue = None;

    let mut left = total;
    let mut sample = (lookup, total);
    let mut recent = Duration::ZERO;
    let tracing = setting("PARITY_SYMBOL_TRACE", 0) == 1;
    let masks: Vec<u128> = if tracing {
        local
            .iter()
            .map(|row| {
                row.as_ref().map_or(0, |items| {
                    items
                        .iter()
                        .enumerate()
                        .filter(|(_, v)| v.is_none())
                        .fold(0u128, |bits, (i, _)| bits | (1u128 << i))
                })
            })
            .collect()
    } else {
        Vec::new()
    };
    let mut events = Vec::new();
    let mut delivered = vec![0u128; depth.len()];
    let mut outside = 0usize;
    let mut speculative = 0usize;
    let mut received = 0;
    let mut last = lookup;
    let decoded;
    let body;
    if let Some(txs) = whole {
        decoded = lookup;
        body = Body::Whole(txs);
    } else {
        let mut jobs = vec![];
        let mut parity = vec![vec![None; layout.r]; layout.stripes];
        let mut remaining = need.clone();

        for (s, &n) in need.iter().enumerate() {
            if n == 0 {
                let src = local[s].take().unwrap();
                let root = roots[s];
                jobs.push((
                    s,
                    compute(move || timed_recover(s, src, &[], root, tracing, start, round, at)),
                ));
            }
        }
        while jobs.len() < layout.stripes {
            let Ok(Some((supplier, p))) =
                tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            else {
                repair.fill(&mut parity, &remaining, &roots).await;
                last = start.elapsed();
                for (s, &n) in remaining.iter().enumerate() {
                    if n == 0 {
                        continue;
                    }
                    let src = local[s].take().unwrap();
                    let shards = std::mem::take(&mut parity[s]);
                    let root = roots[s];
                    jobs.push((
                        s,
                        compute(move || {
                            timed_recover(s, src, &shards, root, tracing, start, round, at)
                        }),
                    ));
                }
                break;
            };
            account(
                early,
                &mut speculative,
                &depth,
                &mut delivered,
                &mut outside,
                supplier,
                &p,
            );
            received += 1;
            let (s, i) = check(&p, &roots, layout.r);
            if tracing {
                events.push((start.elapsed(), "verified", s, i, supplier));
            }
            if remaining[s] == 0 || parity[s][i].is_some() {
                continue;
            }
            parity[s][i] = Some(p[4..4 + WIDTH].to_vec());
            last = start.elapsed();
            arrivals[supplier] = u64::try_from(last.as_micros()).unwrap();
            remaining[s] -= 1;
            left -= 1;
            if p[3] == 1 {
                won += 1;
            }
            if credit > 0 && rescue.is_none() && left > 0 {
                let interval = last - sample.0;
                if interval >= Duration::from_millis(15) {
                    recent = interval / u32::try_from(sample.1 - left).unwrap();
                    sample = (last, left);
                }
                if left <= credit && recent * u32::try_from(left).unwrap() > routes.pull_time(left)
                {
                    if let Some(sender) = weak.upgrade() {
                        let masks = routing::replacements(&remaining, &parity, credit);
                        hedged = left;
                        rescue = Some(tokio::spawn(hedge(
                            proposer.clone(),
                            key,
                            masks,
                            layout.r,
                            sender,
                        )));
                    }
                }
            }
            if remaining[s] == 0 {
                if cancelling {
                    let _ = cancel.send(s);
                    if tracing {
                        events.push((start.elapsed(), "cancel", s, i, supplier));
                    }
                }
                let src = local[s].take().unwrap();
                let shards = std::mem::take(&mut parity[s]);
                let root = roots[s];
                jobs.push((
                    s,
                    compute(move || {
                        timed_recover(s, src, &shards, root, tracing, start, round, at)
                    }),
                ));
            }
        }
        let mut output = vec![vec![]; layout.stripes];
        for (s, job) in jobs {
            if let Some(src) = job.await.unwrap() {
                output[s] = src;
            }
        }
        if output.iter().any(Vec::is_empty) {
            let mut retry = vec![0; layout.stripes];
            for (s, src) in output.iter().enumerate() {
                if src.is_empty() {
                    parity[s] = vec![None; layout.r];
                    retry[s] = u8::try_from(layout.k).unwrap();
                }
            }
            repair.fill(&mut parity, &retry, &roots).await;
            last = start.elapsed();
            for (s, src) in output.iter_mut().enumerate() {
                if src.is_empty() {
                    *src = recover(s, vec![None; layout.k], &parity[s], roots[s])
                        .expect("parity must reconstruct the committed stripe");
                }
            }
        }
        decoded = start.elapsed();
        body = Body::Recovered(
            compute(move || layout.unpack(output).unwrap())
                .await
                .unwrap(),
        );
    }
    let done = start.elapsed();
    if reserve > 0 && rescue.is_none() {
        let (mut stream, _) = proposer.open_bi().await.unwrap();
        stream.write_all(&key).await.unwrap();
        stream.write_all(&[0]).await.unwrap();
        stream.finish().unwrap();
    }
    let repaired = repair.count;
    repair.finish().await;
    while let Some((supplier, p)) = rx.recv().await {
        if tracing {
            let (s, i) = check(&p, &roots, r);
            events.push((start.elapsed(), "late", s, i, supplier));
        }
        account(
            early,
            &mut speculative,
            &depth,
            &mut delivered,
            &mut outside,
            supplier,
            &p,
        );
        received += 1;
    }
    forwarding.await.unwrap();
    for (s, mask) in masks.iter().enumerate() {
        println!(
            "MASK {round} {at} {s} {mask:x} {} {}",
            depth[s],
            lookup.as_micros()
        );
    }
    for (time, kind, s, i, supplier) in events {
        println!(
            "SYMBOL {round} {at} {} {kind} {s} {i} {supplier}",
            time.as_micros()
        );
    }
    if let Some(job) = rescue {
        job.await.unwrap();
    }
    let cap = depth.iter().copied().map(usize::from).sum::<usize>();
    let in_range = delivered
        .iter()
        .map(|mask| usize::try_from(mask.count_ones()).unwrap())
        .sum::<usize>();
    let in_range = in_range - speculative;
    assert!(in_range <= cap);
    println!(
        "GRANTS round={round} receiver={at} cap={cap} in_range={in_range} other_seeds={outside} speculative={speculative}"
    );
    println!(
        "HEADER round={round} receiver={at} us={} early={early}",
        header.as_micros()
    );
    let ms = |d: Duration| d.as_secs_f64() * 1000.;
    let useful: usize = need.iter().copied().map(usize::from).sum();
    println!("REPLAY {{\"receiver\":{at},\"round\":{round},\"done\":{:.2},\"metadata\":{:.2},\"lookup\":{:.2},\"last\":{:.2},\"decoded\":{:.2},\"hedged\":{hedged},\"won\":{won},\"repaired\":{repaired},\"received\":{received},\"useful\":{useful},\"last_useful_us\":{arrivals:?}}}",ms(done),ms(admitted),ms(lookup),ms(last),ms(decoded));
    body
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "shape loopback with replay.sh"]
async fn replay() {
    let n = setting("REPLAY_NODES", 4usize);
    let mesh = tokio::time::timeout(Duration::from_secs(60), Mesh::new(n))
        .await
        .unwrap();
    let mb = setting("REPLAY_MB", 32usize);
    let hit = setting("REPLAY_HIT", 90usize);
    let k = setting("PARITY_K", 64usize);
    let miss = setting("REPLAY_MISS", String::from("scattered"));
    let immediate = setting("PARITY_IMMEDIATE", 1usize) == 1;
    let cap = mb * 1_000_000;
    for round in 0..setting("REPLAY_BLOCKS", 3u32) {
        let txs = transactions(
            Height(20),
            round,
            u32::try_from(cap / (TX_BYTES + 10)).unwrap(),
        );
        let cache = setting("PARITY_CACHE", 1) == 1;
        let records: Vec<_> = txs
            .par_iter()
            .map(|tx| {
                let mut bytes = vec![];
                tx.zcash_serialize(&mut bytes).unwrap();
                (TxHint::from(tx.unmined_id()).0, LocalTx::new(bytes, cache))
            })
            .collect();
        let mut expected = vec![];
        for (_, x) in &records {
            expected.extend_from_slice(&x.bytes);
        }
        let pool: Pool = records.iter().cloned().collect();
        let encoding = Instant::now();
        let layout = Layout::new(
            k,
            k,
            records.iter().map(|(h, x)| (x.bytes.len(), *h)).collect(),
            cap,
        )
        .unwrap();
        let stripes: Vec<_> = (0..layout.stripes)
            .into_par_iter()
            .map(|s| Stripe::encode(s, &layout.local(s, &pool), k))
            .collect();
        let meta = metadata(&layout, &stripes);
        let key = digest(3, &[&meta]);
        let encode = encoding.elapsed();
        let mut pools: Vec<Pool> = (0..n - 1)
            .map(|at| {
                let mine = held(
                    records.len(),
                    hit,
                    miss == "clustered",
                    if miss == "shared" || miss == "private" {
                        0
                    } else {
                        at + setting("PARITY_MASK", 0usize)
                    },
                );
                records
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mine(*i))
                    .map(|(_, x)| x.clone())
                    .collect()
            })
            .collect();
        if setting("PARITY_COLLISION", 0) == 1 {
            let x = pools[0].values_mut().next().unwrap();
            let mut bad = x.bytes.to_vec();
            bad[0] ^= 1;
            *x = LocalTx::new(bad, cache);
        }
        let before = costs();
        let start = Instant::now();
        let tasks: Vec<_> = pools
            .into_iter()
            .enumerate()
            .map(|(at, pool)| {
                tokio::spawn(receive(
                    mesh.links[at + 1].clone(),
                    pool,
                    key,
                    cap,
                    start,
                    at,
                    round,
                ))
            })
            .collect();
        let outputs = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(
                propose(&mesh.links[0], &meta, &stripes, immediate),
                join_all(
                    mesh.links[0]
                        .iter()
                        .flatten()
                        .flat_map(|c| std::iter::repeat_n(
                            c,
                            1 + usize::from(setting("PARITY_RESERVE", 0usize) > 0)
                        ))
                        .map(|c| fallback::serve(c, key, &stripes))
                )
            );
            join_all(tasks).await
        })
        .await
        .expect("60 second delivery deadline");
        let after = costs();
        if setting("PARITY_STATS", 0) == 1 {
            for (src, row) in mesh.links.iter().enumerate() {
                for (dst, c) in row.iter().enumerate() {
                    if let Some(c) = c {
                        let stats = c.stats().await.unwrap();
                        println!("PATH round={round} src={src} dst={dst} lost={} cwnd={} blocked_us={} drops={} rtt_us={}",stats.connection.path.lost_packets,stats.congestion.window,stats.driver.send_blocked.as_micros(),stats.driver.queue_drops,stats.connection.path.rtt.as_micros());
                    }
                }
            }
        }
        for output in outputs {
            let bytes = match output.unwrap() {
                Body::Whole(v) => v.concat(),
                Body::Recovered(v) => v.concat(),
            };
            assert!(bytes == expected);
        }
        println!("REPLAY {{\"round\":{round},\"wire_mb\":{:.3},\"cpu_ms\":{:.1},\"encode_ms\":{:.1},\"meta_bytes\":{}}}",after.0-before.0,after.1-before.1,encode.as_secs_f64()*1000.,meta.len());
    }
    join_all(mesh.endpoints.iter().map(QuicEndpoint::shutdown)).await;
}
