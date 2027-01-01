//! A receiver can ask the proposer for holes once and retry a stripe with
//! parity alone once. A fresh stream binds both requests to this candidate.
use super::*;
use zakura_quic::Conn;

pub(super) async fn serve(c: &Conn, key: Digest, stripes: &[Stripe]) {
    let (mut send, mut recv) = c.accept_bi().await.unwrap();
    let mut binding = [0; 32];
    recv.read_exact(&mut binding).await.unwrap();
    assert_eq!(binding, key);
    for _ in 0..2 {
        let mut flag = [0];
        recv.read_exact(&mut flag).await.unwrap();
        if flag == [0] {
            break;
        }
        let mut masks = vec![0; stripes.len() * 16];
        recv.read_exact(&mut masks).await.unwrap();
        for (s, mask) in masks.chunks_exact(16).enumerate() {
            let wanted = u128::from_le_bytes(mask.try_into().unwrap());
            for (i, x) in stripes[s].parity.iter().enumerate() {
                if wanted & (1 << i) != 0 {
                    send.write_all(x).await.unwrap();
                    send.write_all(&stripes[s].proof(i)).await.unwrap();
                }
            }
        }
    }
    send.finish().unwrap();
}
pub(super) struct Repair {
    send: zakura_quic::SendStream,
    recv: zakura_quic::RecvStream,
    key: Digest,
    rounds: usize,
    pub(super) count: usize,
}
impl Repair {
    pub(super) async fn open(c: &Conn, key: Digest) -> Self {
        let (send, recv) = c.open_bi().await.unwrap();
        Self {
            send,
            recv,
            key,
            rounds: 0,
            count: 0,
        }
    }
    async fn begin(&mut self, flag: u8) {
        if self.rounds == 0 {
            self.send.write_all(&self.key).await.unwrap();
        }
        self.send.write_all(&[flag]).await.unwrap();
    }
    pub(super) async fn fill(
        &mut self,
        shards: &mut [Vec<Option<Vec<u8>>>],
        needs: &[u8],
        roots: &[Roots],
    ) {
        assert!(self.rounds < 2);
        let mut masks = vec![];
        for (stripe, &need) in shards.iter().zip(needs) {
            let mut mask = 0u128;
            for (i, _) in stripe
                .iter()
                .enumerate()
                .filter(|(_, x)| x.is_none())
                .take(need.into())
            {
                mask |= 1 << i;
            }
            assert_eq!(mask.count_ones(), u32::from(need));
            masks.extend_from_slice(&mask.to_le_bytes());
        }
        self.begin(1).await;
        self.rounds += 1;
        self.send.write_all(&masks).await.unwrap();
        for (s, m) in masks.chunks_exact(16).enumerate() {
            let mask = u128::from_le_bytes(m.try_into().unwrap());
            let r = shards[s].len();
            for i in 0..r {
                if mask & (1 << i) == 0 {
                    continue;
                }
                let mut x = vec![0; WIDTH];
                let mut proof = vec![0; usize::try_from(r.ilog2()).unwrap() * 32];
                self.recv.read_exact(&mut x).await.unwrap();
                self.recv.read_exact(&mut proof).await.unwrap();
                assert!(verify(s, i, r, &x, &proof, roots[s].1));
                shards[s][i] = Some(x);
                self.count += 1;
            }
        }
    }
    pub(super) async fn finish(mut self) {
        if self.rounds < 2 {
            self.begin(0).await;
        }
        self.send.finish().unwrap();
    }
}
