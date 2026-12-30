//! Replay recorded peer arrivals through the actual block table on local workers.
//! Keep the arrivals fixed even when the simulated grants change.
use super::*;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc, Arc, Barrier,
    },
    thread,
    time::Instant as Wall,
};
use zakura_rt::sync::Mutex;

const ID: block::Hash = block::Hash([0x18; 32]);
#[derive(Clone)]
struct Event {
    us: u64,
    kind: String,
    peer: u8,
    ids: Vec<u32>,
}

fn load(host: u8) -> Vec<Event> {
    let dir = std::env::var("PEER_REPLAY").unwrap();
    std::fs::read_to_string(format!("{dir}/{host}.txt"))
        .unwrap()
        .lines()
        .map(|line| {
            let mut fields = line.split_whitespace();
            Event {
                us: fields.next().unwrap().parse().unwrap(),
                kind: fields.next().unwrap().to_string(),
                peer: fields.next().unwrap().parse().unwrap(),
                ids: fields
                    .next()
                    .unwrap()
                    .split(',')
                    .map(|x| x.parse().unwrap())
                    .collect(),
            }
        })
        .collect()
}

fn setup(events: &[Event], encoded: &EncodedBody) -> (BlockTable, Vec<PullPeerState>) {
    let now = Instant::now();
    let mut cfg = ZakuraBpv1Config::default().block_config(Profile::W2, Default::default());
    cfg.part_buffer_bytes = 512 << 20;
    let mut table = BlockTable::new(cfg);
    let mut peers = vec![];
    for e in events.iter().filter(|e| e.kind == "path") {
        let peer = node_id(e.peer);
        table.step(
            now,
            BlockInput::PathsObservedBatch {
                estimates: vec![(
                    peer,
                    PathEstimate {
                        min_rtt: Some(Duration::from_micros(e.ids[0].into())),
                        rate_in: Some(e.ids[1].into()),
                        rate_out: None,
                        loss_ppm: None,
                    },
                )],
            },
        );
        peers.push(pull_window(peer, 64));
    }
    assert_eq!(peers.len(), 79);
    admit_meta_seeded(
        &mut table,
        now,
        make_envelope(ID, encoded.coding, encoded.part_root, node_id(29)),
        1,
        &[],
        18,
    );
    (table, peers)
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    Queue,
    Prepared,
    Batch,
    Opportunistic,
}
struct Run<'a> {
    table: Mutex<BlockTable>,
    peers: Vec<PullPeerState>,
    data: &'a EncodedBody,
    held: Vec<AtomicU64>,
    mode: Mode,
    outstanding: AtomicU64,
}
struct Work {
    e: Event,
    due: Wall,
    entered: Wall,
    ready: Wall,
}
struct Sample {
    kind: &'static str,
    lag: u64,
    queue: u64,
    wait: u64,
    hold: u64,
    total: u64,
    grants: usize,
    stripes: usize,
    special: bool,
    skipped: bool,
}
fn ns(d: Duration) -> u64 {
    // The fixture runs for seconds, far below the u64 nanosecond limit.
    d.as_nanos() as u64
}

impl Run<'_> {
    fn prepare(&self, ev: &mut Event) {
        if self.mode != Mode::Queue && ev.kind == "offer" {
            // All 5,332 part indices in the replay fit usize.
            ev.ids.retain(|&i| {
                self.held[i as usize / 64].load(Ordering::Relaxed) & (1 << (i % 64)) == 0
            });
        }
    }

    fn group(&self, group: &[Work], output: &mut Vec<Sample>) {
        let start = Wall::now();
        let offers: Vec<_> = group
            .iter()
            .map(|w| (node_id(w.e.peer), w.e.ids.as_slice()))
            .collect();
        let before = Wall::now();
        let mut table = self.table.lock().unwrap();
        let acquired = Wall::now();
        let result = table.step_offers(Instant::now(), ID, &offers, &self.peers);
        drop(table);
        let released = Wall::now();
        let grants = result
            .outputs
            .iter()
            .map(|o| match o {
                BlockOutput::GrantPull { requested, .. } => requested.iter().count(),
                _ => 0,
            })
            .sum();
        let end = Wall::now();
        for (n, w) in group.iter().enumerate() {
            output.push(Sample {
                kind: "offer",
                lag: ns(w.entered - w.due),
                queue: ns(start - w.ready),
                wait: if n == 0 { ns(acquired - before) } else { 0 },
                hold: if n == 0 { ns(released - acquired) } else { 0 },
                total: ns(end - w.due),
                grants: if n == 0 { grants } else { 0 },
                stripes: 0,
                special: w.e.us == 724440 && w.e.peer == 66,
                skipped: false,
            });
        }
    }

    fn step(&self, item: Work) -> Sample {
        let Work {
            e: ev,
            due,
            entered,
            ready,
        } = item;
        let peer = node_id(ev.peer);
        let special = ev.us == 724440 && ev.peer == 66 && ev.kind == "offer";
        let start = Wall::now();
        let kind = match ev.kind.as_str() {
            "offer" => "offer",
            "flag" => "flag",
            _ => "urgent",
        };
        if ev.ids.is_empty() {
            return Sample {
                kind,
                lag: ns(entered - due),
                queue: ns(start - ready),
                wait: 0,
                hold: 0,
                total: ns(due.elapsed()),
                grants: 0,
                stripes: 0,
                special,
                skipped: true,
            };
        }
        let id = ev.ids[0];
        let input = match ev.kind.as_str() {
            "offer" => BlockInput::PeerAnnounced {
                peer,
                block_id: ID,
                indices: ev.ids,
                peer_states: self.peers.clone(),
            },
            "relay" | "flag" => BlockInput::PushFlagged {
                peer,
                session_gen: 1,
                block_id: ID,
                indices: ev.ids,
                relay: ev.kind == "relay",
                live: true,
            },
            "seed" | "holder" | "pull" => BlockInput::InsertPart {
                block_id: ID,
                // The replay uses indices below 5,332.
                part: self.data.parts[id as usize].clone(),
                from_peer: peer,
                session_gen: 1,
                auth: match ev.kind.as_str() {
                    "seed" => PartAuth::Seed,
                    "holder" => PartAuth::Push,
                    _ => PartAuth::Want(1),
                },
                peer_states: self.peers.clone(),
            },
            _ => unreachable!(),
        };
        let before = Wall::now();
        let mut table = self.table.lock().unwrap();
        let acquired = Wall::now();
        let now = Instant::now();
        if let BlockInput::InsertPart { part, .. } = &input {
            // A part contains at most 65,536 bytes, which fits u64.
            table
                .charge_part(now, &ID, id, peer, 1, part.payload().len() as u64)
                .unwrap();
        }
        let result = table.step(now, input);
        drop(table);
        let released = Wall::now();
        let mut stripes = 0;
        // All fixture stripe and part indices fit usize.
        for event in result.events {
            match event {
                BlockEvent::StripeReachedK { stripe, .. } => {
                    stripes += 1;
                    if self.mode != Mode::Queue {
                        for i in stripe * 86..(stripe + 1) * 86 {
                            self.held[i as usize / 64].fetch_or(1 << (i % 64), Ordering::Relaxed);
                        }
                    }
                }
                BlockEvent::PartInserted {
                    index, first: true, ..
                } if self.mode != Mode::Queue => {
                    self.held[index as usize / 64].fetch_or(1 << (index % 64), Ordering::Relaxed);
                }
                _ => (),
            }
        }
        let grants = result
            .outputs
            .iter()
            .map(|o| match o {
                BlockOutput::GrantPull { requested, .. } => requested.iter().count(),
                _ => 0,
            })
            .sum();
        Sample {
            kind,
            lag: ns(entered - due),
            queue: ns(start - ready),
            wait: ns(acquired - before),
            hold: ns(released - acquired),
            total: ns(due.elapsed()),
            grants,
            stripes,
            special,
            skipped: false,
        }
    }
}

fn execute(events: &[Event], encoded: &EncodedBody, host: u8, mode: Mode, speed: u64, rep: usize) {
    let (table, peers) = setup(events, encoded);
    let run = &Run {
        table: Mutex::new(table),
        peers,
        data: encoded,
        held: (0..(62 * 86 + 63) / 64)
            .map(|_| AtomicU64::new(0))
            .collect(),
        mode,
        outstanding: AtomicU64::new(0),
    };
    let n = 8;
    let mut jobs = vec![vec![]; n];
    for e in events.iter().filter(|e| e.kind != "path") {
        // A u8 peer number fits usize.
        jobs[e.peer as usize % n].push(e.clone());
    }
    let (normal, rx) = mpsc::channel::<Work>();
    let (urgent, ux) = mpsc::channel::<Work>();
    let barrier = Arc::new(Barrier::new(n + 1));
    let origin = Wall::now() + Duration::from_millis(10);
    let samples = thread::scope(|scope| {
        let driver = thread::current();
        let mut workers = vec![];
        for seq in jobs {
            let normal = normal.clone();
            let urgent = urgent.clone();
            let driver = driver.clone();
            let barrier = barrier.clone();
            workers.push(scope.spawn(move || {
                let mut local = Vec::with_capacity(seq.len());
                barrier.wait();
                for mut e in seq {
                    let due = origin + Duration::from_micros(e.us / speed);
                    if let Some(d) = due.checked_duration_since(Wall::now()) {
                        thread::sleep(d);
                    }
                    let entered = Wall::now();
                    run.prepare(&mut e);
                    let is_normal = matches!(e.kind.as_str(), "offer" | "flag");
                    let item = Work {
                        e,
                        due,
                        entered,
                        ready: Wall::now(),
                    };
                    if item.e.ids.is_empty() {
                        local.push(run.step(item));
                        continue;
                    }
                    // Count queued and executing work. Only one peer may
                    // bypass the queue, and only when the writer was idle.
                    let direct = mode == Mode::Opportunistic
                        && run.outstanding.fetch_add(1, Ordering::AcqRel) == 0
                        && item.e.kind == "offer";
                    if direct {
                        local.push(run.step(item));
                        run.outstanding.fetch_sub(1, Ordering::Release);
                    } else {
                        if is_normal {
                            normal.send(item).unwrap();
                        } else {
                            urgent.send(item).unwrap();
                        }
                        driver.unpark();
                    }
                }
                local
            }));
        }
        drop(normal);
        drop(urgent);
        barrier.wait();
        let mut samples = Vec::with_capacity(events.len());
        let mut pending = None;
        let mut group = Vec::with_capacity(16);
        loop {
            let u = ux.try_recv();
            let disconnected = matches!(u, Err(mpsc::TryRecvError::Disconnected));
            let item = match u.or_else(|_| pending.take().map_or_else(|| rx.try_recv(), Ok)) {
                Ok(item) => item,
                Err(mpsc::TryRecvError::Disconnected) if disconnected => break,
                _ => {
                    thread::park_timeout(Duration::from_millis(1));
                    continue;
                }
            };
            if matches!(mode, Mode::Batch | Mode::Opportunistic) && item.e.kind == "offer" {
                let mut size = item.e.ids.len();
                group.push(item);
                while group.len() < 16 {
                    let Ok(next) = rx.try_recv() else { break };
                    size += next.e.ids.len();
                    if next.e.kind != "offer" || size > 4096 {
                        pending = Some(next);
                        break;
                    }
                    group.push(next);
                }
                run.group(&group, &mut samples);
                if mode == Mode::Opportunistic {
                    // The batch contains at most 16 messages, which fits u64.
                    run.outstanding
                        .fetch_sub(group.len() as u64, Ordering::Release);
                }
                group.clear();
            } else {
                samples.push(run.step(item));
                if mode == Mode::Opportunistic {
                    run.outstanding.fetch_sub(1, Ordering::Release);
                }
            }
        }
        for worker in workers {
            samples.extend(worker.join().unwrap());
        }
        samples
    });
    assert_eq!(run.outstanding.load(Ordering::Relaxed), 0);
    assert_eq!(samples.len() + 79, events.len());
    assert_eq!(samples.iter().map(|s| s.stripes).sum::<usize>(), 62);
    run.table.lock().unwrap().assert_invariants();
    for kind in ["offer", "flag", "urgent"] {
        let subset: Vec<_> = samples.iter().filter(|s| s.kind == kind).collect();
        // Only reporting converts nanoseconds to f64. The trials stay below 2^53 ns.
        let pct = |field: fn(&Sample) -> u64, p: usize| {
            let mut vs: Vec<_> = subset.iter().map(|s| field(s)).collect();
            vs.sort_unstable();
            vs[(vs.len() * p).div_ceil(100) - 1] as f64 / 1e6
        };
        let sum =
            |field: fn(&Sample) -> u64| subset.iter().map(|s| field(s)).sum::<u64>() as f64 / 1e6;
        println!(
            "COUNT {host},{mode:?},{speed},{rep},{kind},{}",
            subset.iter().filter(|s| s.hold > 0).count()
        );
        println!("ROW {host},{mode:?},{speed},{rep},{kind},{},{},{},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4}",
            subset.len(),subset.iter().filter(|s|s.skipped).count(),subset.iter().map(|s|s.grants).sum::<usize>(),
            sum(|s|s.hold),sum(|s|s.wait),pct(|s|s.hold,99),pct(|s|s.wait,99),pct(|s|s.lag,99),pct(|s|s.queue,99),
            pct(|s|s.total,50),pct(|s|s.total,90),pct(|s|s.total,99),pct(|s|s.total,100),
            subset.iter().find(|s|s.special).map_or(-1.,|s|s.total as f64/1e6));
    }
}

#[test]
#[ignore = "needs the Cold 17 replay files and private 256 MB build"]
fn cold17_peer_replay() {
    let encoded = encode_body(&Profile::W2, &vec![0; 255_993_258], 32040).unwrap();
    assert_eq!((encoded.coding.stripes, encoded.coding.n), (62, 86));
    let list = |k: &str, d: &str| {
        std::env::var(k)
            .unwrap_or_else(|_| d.to_string())
            .split(',')
            .map(|s| s.parse::<u64>().unwrap())
            .collect::<Vec<_>>()
    };
    // This fixture uses 80 host IDs and at most four repetitions, within u8 and usize.
    for h in list("HOSTS", "30") {
        let events = load(h as u8);
        for speed in list("SPEEDS", "1,4") {
            for rep in 0..list("REPS", "1")[0] as usize {
                let mut modes = [
                    Mode::Queue,
                    Mode::Prepared,
                    Mode::Batch,
                    Mode::Opportunistic,
                ];
                modes.rotate_left(rep % 4);
                for mode in modes {
                    execute(&events, &encoded, h as u8, mode, speed, rep);
                }
            }
        }
    }
}
