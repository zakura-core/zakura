//! Run a single receiver with 79 BPv1 sessions and scripted remote suppliers.
use super::super::{
    test_support::{admit_meta_seeded, make_envelope, node_id, regtest_nu7, start},
    wire::{encode_have_frame, encode_part_frame, HaveForm, PartForm, ZAKURA_CAP_BPV1},
};
use super::*;
use crate::zakura::transport::framed_channel;
use std::sync::OnceLock;

static PROBE: OnceLock<Probe> = OnceLock::new();
pub(crate) struct Probe {
    pub start: Instant,
    pub reached: Mutex<Vec<(u32, u64)>>,
    pub finished: Mutex<Vec<(u32, u64)>>,
    pub proofs: Mutex<HashMap<(NodeId, u32), Instant>>,
    pub samples: Mutex<HashMap<&'static str, Vec<u64>>>,
    pub allplans: AtomicUsize,
    pub allrooms: AtomicUsize,
    pub plans: AtomicUsize,
    pub rooms: AtomicUsize,
    pub grants: AtomicUsize,
    pub bytes: [AtomicUsize; 8],
    pub lengths: Vec<usize>,
    pub ready: AtomicUsize,
    pub sent: AtomicUsize,
}
pub(crate) fn probe() -> Option<&'static Probe> {
    PROBE.get()
}
impl Probe {
    pub fn totals(&self) -> (usize, usize) {
        (
            self.allplans.load(Ordering::Relaxed),
            self.allrooms.load(Ordering::Relaxed),
        )
    }
    pub fn us(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }
    pub fn sample(&self, label: &'static str, d: Duration) {
        lock(&self.samples)
            .entry(label)
            .or_default()
            .push(d.as_nanos() as u64);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires private W2 geometry and Cold 17 input files, one run per process"]
async fn cold17_session_replay() {
    let host: u8 = std::env::var("HOST")
        .unwrap_or("30".into())
        .parse()
        .unwrap();
    let speed: u64 = std::env::var("SPEED")
        .unwrap_or("1".into())
        .parse()
        .unwrap();
    let input = std::fs::read_to_string(format!(
        "{}/{host}.txt",
        std::env::var("PEER_REPLAY").unwrap()
    ))
    .unwrap();
    let mut schedule = vec![vec![]; 80];
    let mut estimates = Vec::new();
    let mut paths = [(Duration::ZERO, 0u64); 80];
    let mut requests = vec![vec![]; 80];
    for line in input.lines() {
        let mut it = line.split_whitespace();
        let us = it.next().unwrap().parse::<u64>().unwrap();
        let kind = it.next().unwrap();
        let peer = it.next().unwrap().parse::<u8>().unwrap();
        let ids: Vec<u32> = it
            .next()
            .unwrap()
            .split(',')
            .map(|i| i.parse().unwrap())
            .collect();
        let flag = match kind {
            "serve" => {
                let stripe = ids[0] / 86;
                let mut requested = super::super::wire::WantBitmap::EMPTY;
                for part in ids {
                    assert_eq!(part / 86, stripe);
                    requested.set(part % 86);
                }
                requests[peer as usize].push((us / speed, stripe, requested));
                continue;
            }
            "path" => {
                paths[peer as usize] = (Duration::from_micros(ids[0].into()), ids[1].into());
                estimates.push((
                    node_id(peer),
                    PathEstimate {
                        min_rtt: Some(Duration::from_micros(ids[0].into())),
                        rate_in: Some(ids[1].into()),
                        rate_out: None,
                        loss_ppm: None,
                    },
                ));
                continue;
            }
            "offer" => HaveFlags::Plain,
            "flag" => HaveFlags::Push,
            "relay" => HaveFlags::Relay,
            _ => continue,
        };
        schedule[peer as usize].push((us / speed, flag, ids));
    }
    let data = Arc::new(encode_body(&Profile::W2, &vec![0; 255_993_258], 32040).unwrap());
    assert_eq!((data.coding.stripes, data.coding.n), (62, 86));
    let id = block::Hash([19; 32]);
    let shutdown = CancellationToken::new();
    let (svc, handle) = start(
        Profile::W2,
        regtest_nu7(),
        node_id(host),
        Bpv1Ports::default(),
        &shutdown,
    );
    let mut ends = vec![];
    for (i, events) in schedule.into_iter().enumerate() {
        if i == host as usize {
            continue;
        }
        let (ct, cr) = framed_channel(64);
        let (co, control) = framed_channel(64);
        let (tx, rx) = framed_channel(256);
        let (dt, mut drain) = framed_channel(256);
        let mut streams = HashMap::new();
        streams.insert(BPV1_CONTROL_KIND, (cr, co));
        streams.insert(BPV1_DATA_KIND, (rx, dt));
        svc.add_peer(Peer::new_with_conn_id_and_direction(
            i as u64 + 1,
            ZakuraPeerId::from_node_id(node_id(i as u8)),
            None,
            ZAKURA_CAP_BPV1,
            ServicePeerDirection::Outbound,
            streams,
            shutdown.child_token(),
        ));
        tokio::spawn(async move { while drain.recv().await.is_some() {} });
        ends.push((i, events, ct, tx, control));
    }
    assert_eq!(handle.live_sessions(), 79);
    time::sleep(Duration::from_millis(30)).await;
    let step = handle.node.change_table(|table| {
        table.step(Instant::now(), BlockInput::PathsObservedBatch { estimates });
        let step = admit_meta_seeded(
            table,
            Instant::now(),
            make_envelope(id, data.coding, data.part_root, node_id(29)),
            1,
            &[],
            18,
        );
        finish_step(table, &*handle.node.fallback, step)
    });
    handle.node.dispatch_block_step(step);
    let start = Instant::now() + Duration::from_millis(20);
    let p = PROBE.get_or_init(|| Probe {
        start,
        reached: Default::default(),
        finished: Default::default(),
        proofs: Default::default(),
        samples: Default::default(),
        allplans: Default::default(),
        allrooms: Default::default(),
        plans: Default::default(),
        rooms: Default::default(),
        grants: Default::default(),
        bytes: Default::default(),
        lengths: data
            .parts
            .iter()
            .map(|part| part.wire_payload().len())
            .collect(),
        ready: Default::default(),
        sent: Default::default(),
    });
    for (i, events, ct, tx, control) in ends {
        let mut control = control;
        let body = data.clone();
        let (rtt, rate) = paths[i];
        let mut serves = std::mem::take(&mut requests[i]).into_iter().peekable();
        tokio::spawn(async move {
            let mut next_id = 1;
            let mut reply_at = start;
            let mut replies = VecDeque::new();
            let mut done = [None; 62];
            let mut chosen = vec![false; 5332];
            let mut events = events.into_iter().peekable();
            let mut sent = vec![false; 5332];
            let mut offered = vec![None; 5332];
            loop {
                let due = start + Duration::from_micros(events.peek().map_or(30_000_000, |e| e.0));
                let serve_at =
                    start + Duration::from_micros(serves.peek().map_or(30_000_000, |e| e.0));
                let reply = replies
                    .front()
                    .map_or(start + Duration::from_secs(30), |&(t, _, _, _)| t);
                tokio::select! {
                    _=time::sleep_until(serve_at),if serves.peek().is_some()=>{
                        let (_,stripe,requested)=serves.next().unwrap();
                        let want=Bpv1Message::Want{want_id:next_id,block_id:id,stripe,requested, form: PartForm::Proven, };
                        next_id+=1;
                        if ct.send(encode_frame(&want).unwrap()).await.is_err(){break}
                    }
                    _=time::sleep_until(reply),if !replies.is_empty()=>{
                        let (_,want_id,stripe,parts):(Instant,u32,u32,Vec<(usize,Instant)>)=replies.pop_front().unwrap();
                        let mut count=0;
                        for (n,depart) in parts{
                            let part=&body.parts[n];
                            let bytes=part.wire_payload().len();
                            chosen[n]=false;
                            if done[stripe as usize].is_some_and(|t| t<=depart) {
                                p.bytes[2].fetch_add(bytes,Ordering::Relaxed);
                            }else if !std::mem::replace(&mut sent[n],true) {
                                if tx.send(encode_part_frame(id,part)).await.is_err(){return}
                                p.bytes[3].fetch_add(bytes,Ordering::Relaxed);
                                count+=1;
                            }else{
                                p.bytes[4].fetch_add(bytes,Ordering::Relaxed);
                            }
                        }
                        if tx.send(encode_frame(&Bpv1Message::WantEnd{want_id,sent:count,reason:WantEndReason::Served, form: PartForm::Proven, }).unwrap()).await.is_err(){break}
                    }
                    received=control.recv()=>{
                        let Some(f)=received else{break};
                        let now=Instant::now();
                        match decode_frame(&f).unwrap(){
                            Bpv1Message::StripeDone{stripe,..}=>done[stripe as usize]=Some(now+rtt/2),
                            Bpv1Message::Want{want_id,stripe,requested,..}=>{
                                let mut parts=Vec::new();
                                reply_at=reply_at.max(now+rtt/2);
                                for slot in requested.iter(){
                                    let n=(stripe*86+slot) as usize;
                                    let bytes=body.parts[n].wire_payload().len();
                                    p.bytes[0].fetch_add(bytes,Ordering::Relaxed);
                                    if let Some(at)=offered[n]{p.sample("offer_want",now-at)}
                                    if host==30 && n==3684 {println!("CASE peer={i} want_us={}",p.us());}
                                    if !sent[n] && !chosen[n]{
                                        chosen[n]=true;
                                        p.bytes[1].fetch_add(bytes,Ordering::Relaxed);
                                        parts.push((n,reply_at));
                                        reply_at+=Duration::from_secs_f64(bytes as f64/rate as f64);
                                    }
                                }
                                replies.push_back((reply_at+rtt/2,want_id,stripe,parts));
                                p.grants.fetch_add(1,Ordering::Relaxed);
                            }
                            _=>{}
                        }
                    }
                    _=time::sleep_until(due),if events.peek().is_some()=>{
                        let (_,flag,mut ids)=events.next().unwrap();
                        ids.retain(|&n|!sent[n as usize]);
                        if ids.is_empty(){continue;}
                        let now=Instant::now();
                        p.sample("inject",now.saturating_duration_since(due));
                        if flag==HaveFlags::Plain{
                            for &idx in &ids {offered[idx as usize].get_or_insert(now);}
                            if host==30 && i==66 && ids.contains(&3684){println!("CASE peer=66 offer_us={}",p.us());}
                        }
                        if tx.send(encode_have_frame(id,flag,HaveForm::smaller(5332,ids.len()),&ids).unwrap()).await.is_err(){break}
                        if flag.push(){
                            for n in ids{
                                if !std::mem::replace(&mut sent[n as usize],true) && tx.send(encode_part_frame(id,&body.parts[n as usize])).await.is_err(){return}
                            }
                        }
                    }
                }
            }
        });
    }
    while p.us() < 2_000_000 {
        time::sleep(Duration::from_millis(3)).await;
    }
    let bytes = p.bytes.each_ref().map(|v| v.load(Ordering::Relaxed));
    println!("TRAFFIC requested={} queued={} cancelled={} sent={} raced={} useful={} returned={} served={}",bytes[0],bytes[1],bytes[2],bytes[3],bytes[4],bytes[5],bytes[6],bytes[7]);
    let live = handle.live_sessions();
    println!("PHASE {:?}", handle.block_phase(&id));
    handle.node.lock_table().assert_invariants();
    let mut finished = lock(&p.finished).clone();
    let reached = lock(&p.reached).clone();
    shutdown.cancel();
    finished.sort_unstable();
    let prefix = |n| finished.iter().take(n).map(|q| q.1).max().unwrap_or(0);
    let count = |v: &AtomicUsize| v.load(Ordering::Relaxed);
    println!("RESULT host={host} speed={speed} live={live} reached={} finished={} last_us={} prefix16_us={} prefix32_us={} decode_us={} wants={} ready={} inserts_plan={} inserts_room={} deliveries={}",reached.len(),finished.len(),reached.last().map_or(0,|q|q.1),prefix(16),prefix(32),prefix(62),count(&p.grants),count(&p.ready),count(&p.plans),count(&p.rooms),count(&p.sent));
    for (key, mut v) in lock(&p.samples).clone() {
        v.sort_unstable();
        let q = |n: usize| v[(v.len() * n).div_ceil(100) - 1] as f64 / 1e6;
        println!(
            "SAMPLE {key} n={} p50={:.4} p99={:.4} max={:.4} sum={:.4}",
            v.len(),
            q(50),
            q(99),
            q(100),
            v.iter().sum::<u64>() as f64 / 1e6
        );
    }
    assert_eq!((live, reached.len(), finished.len()), (79, 62, 62));
}
