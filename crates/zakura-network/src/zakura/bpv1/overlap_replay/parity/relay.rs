//! Only proposer seeds enter this relay. Each stream belongs to one candidate.
//! All owners share a range. Unique ownership limits total delivery to its width.
use super::net::{Packet, BATCH};
use super::*;
use tokio::sync::{broadcast, mpsc};
use zakura_quic::{RecvStream, SendStream};

const END: u16 = u16::MAX;

#[derive(Clone, Copy)]
struct Grant {
    start: u8,
    end: u8,
    left: u8,
    seen: u128,
}

impl Grant {
    fn parse([start, end, cap]: [u8; 3], r: usize) -> Option<Self> {
        if start > end || usize::from(end) > r || cap > end - start || r > 128 {
            return None;
        }
        Some(Self {
            start,
            end,
            left: cap,
            seen: 0,
        })
    }

    fn take(&mut self, index: u8) -> bool {
        if self.left == 0 || index < self.start || index >= self.end {
            return false;
        }
        let bit = 1u128 << index;
        if self.seen & bit != 0 {
            return false;
        }
        self.seen |= bit;
        self.left -= 1;
        true
    }
}

/// The proposer visits each owner once per cycle. No owner can hold
/// more than ceil(width / owners) indices in a prefix.
pub(super) fn subscribe_bytes(depth: &[u8], owners: usize) -> Arc<[u8]> {
    let owners = u8::try_from(owners).unwrap();
    depth
        .iter()
        .flat_map(|&end| [0, end, end.div_ceil(owners)])
        .collect()
}

pub(super) async fn subscribe(
    mut control: SendStream,
    mut data: RecvStream,
    mut grants: tokio::sync::watch::Receiver<Arc<[u8]>>,
    r: usize,
    at: usize,
    tx: mpsc::Sender<(usize, Packet)>,
    mut completed: broadcast::Receiver<usize>,
) {
    grants.changed().await.unwrap();
    let exact = grants.borrow_and_update().clone();
    control.write_all(&exact).await.unwrap();
    let size = 4 + WIDTH + usize::try_from(r.ilog2()).unwrap() * 32;
    let mut open = true;
    loop {
        let mut count = [0];
        tokio::select! {
            biased;
            result=completed.recv(),if open=>{
                if let Ok(s)=result{
                    control.write_all(&u16::try_from(s).unwrap().to_le_bytes()).await.unwrap();
                }else{open=false;}
                continue;
            }
            read=data.read_exact(&mut count)=>{read.unwrap();}
        }
        let n = usize::from(count[0]);
        if n == 0 {
            break;
        }
        assert!(n <= BATCH);
        let mut frame = vec![0; size * n];
        data.read_exact(&mut frame).await.unwrap();
        for p in frame.chunks_exact(size) {
            tx.send((at + 1, Arc::from(p))).await.unwrap();
        }
    }
    control.write_all(&END.to_le_bytes()).await.unwrap();
    control.finish().unwrap();
}

pub(super) async fn serve(
    mut send: SendStream,
    mut control: RecvStream,
    key: Digest,
    mut seeds: mpsc::Receiver<Packet>,
    len: usize,
    r: usize,
    interest: rank::Interest,
    omit: bool,
) {
    let mut request = [0; 33];
    control.read_exact(&mut request).await.unwrap();
    assert_eq!(request[..32], key);
    assert!(request[32] <= 1);
    let mut bytes = vec![0; len * 3];
    let mut first = vec![false; len];
    let mut deferred = None;
    let mut sent = 0;
    {
        let exact = control.read_exact(&mut bytes);
        tokio::pin!(exact);
        loop {
            tokio::select! {
                biased;
                result=&mut exact=>{result.unwrap();break;}
                packet=seeds.recv(), if request[32]==1=>{
                    let Some(p) = packet else {exact.await.unwrap();break;};
                    if p[2]!=0 {
                        deferred=Some(p);
                        exact.await.unwrap();
                        break;
                    }
                    let s=usize::from(u16::from_le_bytes([p[0],p[1]]));
                    if omit || first[s] {continue;}
                    first[s]=true;
                    let mut frame=Vec::with_capacity(p.len()+1);
                    frame.push(1);
                    frame.extend_from_slice(&p);
                    send.write_all(&frame).await.unwrap();
                    sent+=1;
                }
            }
        }
    }
    let mut grants: Vec<_> = bytes
        .chunks_exact(3)
        .map(|b| Grant::parse(b.try_into().unwrap(), r).expect("valid replay grant"))
        .collect();
    for (s, g) in grants.iter_mut().enumerate() {
        if first[s] && g.end > 0 {
            assert!(g.take(0));
        }
        interest.set(s, g.end);
    }
    let (commands, mut inbox) = mpsc::channel(len);
    let read = tokio::spawn(async move {
        loop {
            let mut buf = [0; 2];
            control.read_exact(&mut buf).await.unwrap();
            let s = u16::from_le_bytes(buf);
            if s == END {
                break;
            }
            interest.set(usize::from(s), 0);
            commands.send(usize::from(s)).await.unwrap();
        }
    });
    let mut batch = Vec::with_capacity(BATCH);
    let mut frame = Vec::with_capacity(68000);
    let early_sent = sent;
    let mut cancelled = 0;
    loop {
        if let Some(p) = deferred.take() {
            batch.push(p);
        } else {
            tokio::select! {
                biased;
                Some(s)=inbox.recv()=>{grants[s].left=0;continue;}
                n=seeds.recv_many(&mut batch,BATCH)=>{if n==0{break;}}
            }
        }
        frame.clear();
        frame.push(0);
        for p in batch.drain(..) {
            let s = usize::from(u16::from_le_bytes([p[0], p[1]]));
            let grant = &mut grants[s];
            if omit || !grant.take(p[2]) {
                continue;
            }
            frame[0] += 1;
            frame.extend_from_slice(&p);
        }
        if frame[0] > 0 {
            sent += usize::from(frame[0]);
            send.write_all(&frame).await.unwrap();
        }
    }
    send.write_all(&[0]).await.unwrap();
    send.finish().unwrap();
    while inbox.recv().await.is_some() {
        cancelled += 1;
    }
    read.await.unwrap();
    println!("RELAY sent={sent} late_cancels={cancelled} early={early_sent}");
}

#[test]
fn range_accepts_any_distinct_indices_up_to_cap() {
    let mut g = Grant::parse([3, 12, 2], 64).unwrap();
    assert!(!g.take(2));
    assert!(!g.take(12));
    assert!(g.take(11));
    assert!(!g.take(11));
    assert!(g.take(4));
    assert!(!g.take(7));
    assert!(Grant::parse([4, 3, 0], 64).is_none());
    assert!(Grant::parse([0, 65, 1], 64).is_none());
    assert!(Grant::parse([0, 1, 2], 64).is_none());
    assert!(!Grant::parse([0, 0, 0], 64).unwrap().take(0));
}

#[test]
fn more_owners_cannot_multiply_credit() {
    for owners in [1, 3, 8, 79] {
        for end in 0..=128u8 {
            let request = subscribe_bytes(&[end], owners);
            let grant = Grant::parse(request.as_ref().try_into().unwrap(), 128).unwrap();
            let mut peers = vec![grant; owners];
            let mut sent = 0;
            for i in (0..128u8).rev() {
                let at = usize::from(i) % owners;
                sent += usize::from(peers[at].take(i));
            }
            assert_eq!(sent, usize::from(end));
        }
    }
}
