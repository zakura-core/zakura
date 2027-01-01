//! Authenticate the solved candidate before granting work. Only proofs from
//! the proposer or a negotiated terminal import permit forwarding. Local transactions stay provisional.
use super::super::super::compact::private_switch;
use super::*;
use zakura_rt::sync::oneshot;

struct Claim<'a>(&'a SharedNode, block::Hash, ClaimRelease);
impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.0.fallback.release(self.1, self.2);
    }
}

fn one_tx_per_symbol(layout: &Layout) -> bool {
    layout.symbols.len() == layout.hints.len()
        && layout.symbols.iter().enumerate().all(|(i, range)| {
            matches!(&layout.extents[range.clone()], [e] if e.tx == i && e.start == 0
                && e.offset == 0 && e.len == layout.hints[i].0)
        })
}

fn write_symbol(local: &[Option<UnminedTx>], j: usize, buf: &mut Vec<u8>) -> Option<()> {
    buf.clear();
    if let Some(entry) = local.get(j) {
        let tx = entry.as_ref()?;
        tx.transaction().zcash_serialize(buf).ok()?;
        if buf.len() != tx.size() {
            return None;
        }
    }
    // The last group of stripes can have trailing zero symbols.
    buf.resize(WIDTH, 0);
    Some(())
}

fn direct_hit(
    layout: &Layout,
    roots: &[Digest],
    local: &[Option<UnminedTx>],
    cache: &[codec::CachedRow],
) -> bool {
    (0..layout.stripes).into_par_iter().all(|s| {
        let mut hash = blake3::Hasher::new();
        hash.update(codec::VERSION).update(&[0]);
        let mut buf = Vec::with_capacity(WIDTH);
        for i in 0..K {
            let j = s + i * layout.stripes;
            if let Some(Some(hit)) = cache.get(s).and_then(|row| row.get(i)) {
                hash.update(hit.digest());
                continue;
            }
            if write_symbol(local, j, &mut buf).is_none() {
                return false;
            }
            hash.update(&codec::digest(4, &[&buf]));
        }
        hash.finalize().as_bytes() == &roots[s]
    })
}

fn lookup(
    layout: &Layout,
    roots: &[Digest],
    pool: Option<Arc<zakura_node_services::mempool::port::PoolSnapshot>>,
) -> (Vec<Option<UnminedTx>>, Vec<Sources>, Vec<codec::CachedRow>) {
    let local: Vec<_> = layout
        .hints
        .par_iter()
        .map(|(size, key)| {
            let tx = &pool
                .as_ref()?
                .hinted_prefix(&TxHint(*key), layout.hint_width)?
                .transaction;
            (tx.size() == *size).then(|| tx.clone())
        })
        .collect();
    let full = local.iter().all(Option::is_some);
    if one_tx_per_symbol(layout) {
        let cache: Vec<codec::CachedRow> = match pool.as_ref().filter(|p| p.has_parity_cache()) {
            Some(pool) => (0..layout.stripes)
                .into_par_iter()
                .map(|s| {
                    (0..K)
                        .map(|i| {
                            let tx = local.get(s + i * layout.stripes)?.as_ref()?;
                            pool.parity_symbol(tx.id())
                        })
                        .collect()
                })
                .collect(),
            None => Vec::new(),
        };
        if full && direct_hit(layout, roots, &local, &cache) {
            return (local, vec![], vec![]);
        }
        // Aligned assembly reuses the original transaction for each authenticated hit.
        // Only the general assembly path needs an owned copy of every symbol.
        let borrow = private_switch("WAVE_ALIGNED_ASSEMBLY");
        let stripes = (0..layout.stripes)
            .into_par_iter()
            .map(|s| {
                (0..K)
                    .map(|i| {
                        if let Some(bytes) = cached_bytes(&cache, s, i) {
                            return (!borrow).then(|| bytes.to_vec());
                        }
                        let mut buf = Vec::with_capacity(WIDTH);
                        write_symbol(&local, s + i * layout.stripes, &mut buf)?;
                        Some(buf)
                    })
                    .collect()
            })
            .collect();
        return (local, stripes, cache);
    }
    let bytes: codec::Pool = local
        .par_iter()
        .zip(&layout.hints)
        .filter_map(|(tx, (_, key))| {
            let bytes = tx.as_ref()?.transaction().zcash_serialize_to_vec().ok()?;
            Some((*key, codec::LocalTx::new(bytes, full)))
        })
        .collect();
    if full && layout.complete(&bytes, roots).is_some() {
        return (local, vec![], vec![]);
    }
    let stripes = (0..layout.stripes)
        .into_par_iter()
        .map(|s| layout.local(s, &bytes))
        .collect();
    (local, stripes, vec![])
}

fn cached_bytes(cache: &[codec::CachedRow], s: usize, i: usize) -> Option<&[u8]> {
    cache.get(s)?.get(i)?.as_ref()?.bytes()
}

struct StripeStream {
    layout: Arc<Layout>,
    missing: Vec<bool>,
    handle: Arc<dyn BlockStreamHandle>,
    // Count each admitted decode until either it returns its row or its
    // speculative parser finishes. A decode never waits for a permit.
    in_flight: AtomicUsize,
    width: usize,
    deferred: Option<Mutex<VecDeque<PendingParse>>>,
}

struct PendingParse {
    stripe: usize,
    row: Sources,
    reply: oneshot::Sender<Option<(Sources, Parsed)>>,
}

type Parsed = Vec<(usize, UnminedTx)>;

impl StripeStream {
    fn start_decode(&self) {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
    }

    fn complete(
        self: Arc<Self>,
        stripe: usize,
        recovered: Option<Sources>,
        reply: oneshot::Sender<Option<(Sources, Parsed)>>,
    ) {
        let Some(row) = recovered else {
            self.release();
            let _ = reply.send(None);
            return;
        };
        if !reply.is_closed() && self.in_flight.load(Ordering::Relaxed) <= self.width {
            self.schedule(PendingParse { stripe, row, reply });
            return;
        }
        if let Some(queue) = &self.deferred {
            let mut pending = lock(queue);
            // Keep at most one additional wave. The block-local queue owns
            // the existing row and reply, never a copy of the symbols.
            if !reply.is_closed() && pending.len() < self.width {
                pending.push_back(PendingParse { stripe, row, reply });
                drop(pending);
                self.release();
                return;
            }
        }
        self.release();
        let _ = reply.send(Some((row, Vec::new())));
    }

    fn release(self: &Arc<Self>) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        let Some(queue) = &self.deferred else { return };
        let mut pending = lock(queue);
        if !pending.is_empty()
            && self
                .in_flight
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    (n < self.width).then_some(n + 1)
                })
                .is_ok()
        {
            let job = pending
                .pop_front()
                .expect("the queue is locked and nonempty");
            drop(pending);
            self.clone().schedule(job);
        }
    }

    fn schedule(self: Arc<Self>, job: PendingParse) {
        let handle = self.handle.clone();
        handle.schedule_parse(Box::new(move || {
            let PendingParse { stripe, row, reply } = job;
            // If new decode work filled the worker budget, leave parsing to assembly.
            let parsed =
                if !reply.is_closed() && self.in_flight.load(Ordering::Relaxed) <= self.width {
                    self.submit(stripe, &row)
                } else {
                    Vec::new()
                };
            self.release();
            let _ = reply.send(Some((row, parsed)));
        }));
    }

    // Only the authenticated row determines the bytes. A split transaction
    // still needs the canonical assembly pass across multiple symbols.
    fn submit(&self, stripe: usize, row: &Sources) -> Parsed {
        let mut parsed = Vec::new();
        for (slot, symbol) in row.iter().enumerate() {
            let ordinal = stripe + slot * self.layout.stripes;
            let Some(range) = self.layout.symbols.get(ordinal) else {
                break;
            };
            for e in &self.layout.extents[range.clone()] {
                let (len, hint) = self.layout.hints[e.tx];
                if !self.missing[e.tx] || e.start != 0 || e.len != len {
                    continue;
                }
                let Some(mut bytes) = symbol
                    .as_ref()
                    .and_then(|buf| buf.get(e.offset..e.offset + len))
                else {
                    continue;
                };
                let Ok(tx) = Transaction::zcash_deserialize_bounded(&mut bytes) else {
                    continue;
                };
                if bytes.is_empty() {
                    let tx = UnminedTx::from_parsed(tx, len);
                    if self.layout.matches_hint(TxHint::from(tx.id()).0, hint) {
                        parsed.push((e.tx, tx));
                    }
                }
            }
        }
        if !parsed.is_empty() {
            self.handle
                .push_recovered(parsed.iter().map(|(_, tx)| tx.clone()).collect());
        }
        parsed
    }
}

// In this layout each stripe owns disjoint transaction positions. Release
// buffers on the workers that validate their padding and parse missing entries.
fn assemble_aligned(
    layout: &Layout,
    local: &mut [Option<UnminedTx>],
    uncertain: &[u64],
    sources: Vec<Sources>,
    parsed: Vec<Parsed>,
) -> Option<()> {
    if sources.len() != layout.stripes || uncertain.len() != layout.stripes {
        return None;
    }
    for (s, &bits) in uncertain.iter().enumerate() {
        let mut missing = bits;
        while missing != 0 {
            let i = usize::try_from(missing.trailing_zeros()).ok()?;
            if let Some(tx) = local.get_mut(s + i * layout.stripes) {
                *tx = None;
            }
            missing &= missing - 1;
        }
    }
    for (index, tx) in parsed.into_iter().flatten() {
        *local.get_mut(index)? = Some(tx);
    }
    let restored: Option<Vec<Parsed>> = sources
        .into_par_iter()
        .enumerate()
        .map(|(s, row)| {
            if row.len() != K {
                return None;
            }
            let mut indices = Vec::new();
            let mut txs = Vec::new();
            for (slot, symbol) in row.into_iter().enumerate() {
                let j = s + slot * layout.stripes;
                let len = layout.hints.get(j).map_or(0, |&(len, _)| len);
                let Some(bytes) = symbol else {
                    // An absent buffer is legal only for an authenticated snapshot hit.
                    if uncertain[s] & (1 << slot) != 0 || local.get(j)?.is_none() {
                        return None;
                    }
                    continue;
                };
                if bytes.len() != WIDTH || bytes.get(len..)?.iter().any(|&b| b != 0) {
                    return None;
                }
                if len == 0 || local.get(j)?.is_some() {
                    continue;
                }
                let mut input = bytes.get(..len)?;
                let tx = Transaction::zcash_deserialize_bounded(&mut input).ok()?;
                if !input.is_empty() {
                    return None;
                }
                indices.push(j);
                txs.push((tx, len));
            }
            let mut after = Vec::with_capacity(indices.len());
            let mut groups = txs.into_iter();
            for positions in indices.chunks(UnminedTx::AUTH_BATCH_SIZE) {
                let group = groups.by_ref().take(positions.len()).collect();
                for (&index, tx) in positions.iter().zip(UnminedTx::from_parsed_group(group)) {
                    if !layout.matches_hint(TxHint::from(tx.id()).0, layout.hints[index].1) {
                        return None;
                    }
                    after.push((index, tx));
                }
            }
            Some(after)
        })
        .collect();
    for (index, tx) in restored?.into_iter().flatten() {
        local[index] = Some(tx);
    }
    Some(())
}

fn assemble(
    layout: &Layout,
    mut local: Vec<Option<UnminedTx>>,
    uncertain: Vec<u64>,
    sources: Vec<Sources>,
    coinbase: Transaction,
    parsed: Vec<Parsed>,
) -> Option<Vec<UnminedTx>> {
    let mut result = Vec::with_capacity(local.len() + 1);
    result.push(coinbase.into());
    if sources.is_empty() || (private_switch("WAVE_ALIGNED_ASSEMBLY") && one_tx_per_symbol(layout))
    {
        if !sources.is_empty() {
            assemble_aligned(layout, &mut local, &uncertain, sources, parsed)?;
        }
        for tx in local {
            result.push(tx?);
        }
    } else {
        // Layout emits each transaction's extents consecutively. Keep one
        // slice table for the block so single-piece transactions need no allocation.
        let mut pieces = Vec::with_capacity(layout.extents.len());
        let mut view = vec![0..0; local.len()];
        for ordinal in 0..layout.stripes * K {
            let stripe = ordinal % layout.stripes;
            let index = ordinal / layout.stripes;
            let symbol = sources.get(stripe)?.get(index)?.as_ref()?;
            let mut used = 0;
            if let Some(range) = layout.symbols.get(ordinal) {
                for e in &layout.extents[range.clone()] {
                    if uncertain[stripe] & (1 << index) != 0 {
                        local[e.tx] = None;
                    }
                    if e.start == 0 {
                        view[e.tx].start = pieces.len();
                    }
                    used = e.offset + e.len;
                    pieces.push(symbol.get(e.offset..used)?);
                    view[e.tx].end = pieces.len();
                }
            }
            if symbol[used..].iter().any(|&x| x != 0) {
                return None;
            }
        }
        // These entries came from successful stripe recovery, after the
        // root checks. Reuse them only after demoting all provisional hits.
        for (index, tx) in parsed.into_iter().flatten() {
            local[index] = Some(tx);
        }
        let after: Option<Vec<_>> = view
            .into_par_iter()
            .zip(local)
            .zip(&layout.hints)
            .map(|((range, known), (len, h))| {
                // Only reuse transactions that survived the stripe-root check.
                if let Some(tx) = known {
                    return Some(tx);
                }
                let pieces = &pieces[range];
                let joined;
                let bytes = if let [slice] = pieces {
                    *slice
                } else {
                    joined = pieces.concat();
                    &joined
                };
                let mut input = bytes;
                let tx = Transaction::zcash_deserialize_bounded(&mut input).ok()?;
                if !input.is_empty() {
                    return None;
                }
                let tx = UnminedTx::from_parsed(tx, *len);
                layout
                    .matches_hint(TxHint::from(tx.id()).0, *h)
                    .then_some(tx)
            })
            .collect();
        result.extend(after?);
    }
    Some(result)
}

// A timer flushes the same map to all suppliers independently of repair.
#[derive(Default)]
struct Batch {
    pending: usize,
    deadline: Option<BoxFuture<'static, ()>>,
}

impl Batch {
    fn add(&mut self, last: bool) -> bool {
        self.pending += 1;
        if self.pending == 32 || last {
            *self = Self::default();
            return true;
        }
        if self.pending == 1 {
            self.deadline = Some(Box::pin(time::sleep(Duration::from_millis(10))));
        }
        false
    }
}

struct Recovery {
    exchange: Option<local_tx::Exchange>,
    jobs: Vec<Option<oneshot::Receiver<Option<(Sources, Parsed)>>>>,
    stream: Option<Arc<StripeStream>>,
    remaining: Vec<usize>,
    source: Vec<Sources>,
    cache: Vec<codec::CachedRow>,
    parity: Vec<Sources>,
    seen: Vec<u128>,
    direct: Vec<u128>,
    saved: Vec<Packet>,
    cancellations: Vec<u8>,
    batch: Batch,
    left: usize,
    owner: NodeId,
    source_roots: Vec<Digest>,
    parity_roots: Vec<Digest>,
}
impl Recovery {
    #[cfg(test)]
    fn new(source: Vec<Sources>, roots: Vec<Roots>, owner: NodeId) -> Self {
        let mut state = Self::pending(roots.len(), owner);
        (state.source_roots, state.parity_roots) = roots.into_iter().unzip();
        let remaining: Vec<usize> = source
            .iter()
            .map(|row| row.iter().filter(|x| x.is_none()).count())
            .collect();
        state.left = remaining.iter().sum();
        state.remaining = remaining;
        state.source = source;
        state
    }

    fn pending(len: usize, owner: NodeId) -> Self {
        Self {
            exchange: None,
            left: 0,
            remaining: vec![],
            source: vec![],
            cache: Vec::new(),
            source_roots: vec![],
            parity_roots: vec![],
            owner,
            stream: None,
            jobs: (0..len).map(|_| None).collect(),
            parity: vec![vec![None; r()]; len],
            direct: vec![0; len],
            seen: vec![0; len],
            saved: vec![],
            cancellations: vec![0; len.div_ceil(8)],
            batch: Batch::default(),
        }
    }

    fn cancel(&mut self, routes: &mut Routes, s: usize) {
        let bit = 1 << (s % 8);
        let word = &mut self.cancellations[s / 8];
        // Direct repair after a failed decode does not create new demand.
        if *word & bit != 0 {
            return;
        }
        *word |= bit;
        routes.trace.record(9, None, s, 0, 0);
        if self.batch.add(self.left == 0) {
            routes.cancel_map(&self.cancellations);
        }
    }

    async fn next(&mut self, routes: &mut Routes, rx: &mut Incoming) -> Option<Event> {
        if let Some(deadline) = &mut self.batch.deadline {
            zakura_rt::select! {
                biased;
                _=deadline => {
                    self.batch = Batch::default();
                    routes.cancel_map(&self.cancellations);
                }
                event=rx.recv()=>return event,
            }
        }
        rx.recv().await
    }

    async fn finish_decode(
        &mut self,
        routes: &mut Routes,
        rx: &mut Incoming,
        mut result: oneshot::Receiver<Option<(Sources, Parsed)>>,
    ) -> Option<Option<(Sources, Parsed)>> {
        loop {
            zakura_rt::select! {
                biased;
                decoded = &mut result => return decoded.ok(),
                event = rx.recv() => self.handle(routes, event?),
            }
        }
    }

    fn decode(&mut self, s: usize, trace: &Trace) {
        let source = std::mem::take(&mut self.source[s]);
        // A failed decode discards this row's tentative pool hits before repair.
        let cache = self
            .cache
            .get_mut(s)
            .map(std::mem::take)
            .unwrap_or_default();
        let parity = std::mem::take(&mut self.parity[s]);
        let roots = (self.source_roots[s], self.parity_roots[s]);
        let (tx, rx) = oneshot::channel();
        self.jobs[s] = Some(rx);
        let trace = trace.clone();
        let stream = self.stream.clone();
        if let Some(st) = &stream {
            st.start_decode();
        }
        trace.record(6, None, s, 0, 0);
        rayon::spawn(move || {
            trace.record(7, None, s, 0, 0);
            let result = codec::recover_cached(s, source, &parity, roots, cache);
            trace.record(8, None, s, 0, u64::from(result.is_some()));
            if let Some(st) = stream {
                st.complete(s, result, tx);
            } else {
                let _ = tx.send(result.map(|row| (row, Vec::new())));
            }
        });
    }
    fn repair(&self, routes: &Routes) {
        let mut masks = Vec::with_capacity(self.parity_roots.len() * 8);
        for (s, seen) in self.seen.iter().enumerate() {
            let mut mask = 0u64;
            let mut missing = self.remaining[s];
            for i in 0..K {
                if missing == 0 {
                    break;
                }
                if seen & (1 << i) == 0 {
                    mask |= 1 << i;
                    missing -= 1;
                }
            }
            masks.extend_from_slice(&mask.to_le_bytes());
        }
        routes.send(self.owner, REPAIR, &masks);
    }

    fn handle(&mut self, routes: &mut Routes, event: Event) {
        let Some(j) = routes.index(&event) else {
            return;
        };
        if matches!(event.kind, TX_HAVE | TX_WANT) {
            if let Some(exchange) = self.exchange.as_mut() {
                exchange.control(routes, &event, &self.remaining);
            }
            return;
        }
        if event.kind == TX_DATA {
            if self.exchange.is_none() {
                return;
            }
            let mut unused = 0;
            for record in event.body().chunks_exact(local_tx::SIZE) {
                let s = usize::from(u16::from_le_bytes([record[0], record[1]]));
                let i = usize::from(record[2]);
                if !self
                    .exchange
                    .as_mut()
                    .is_some_and(|exchange| exchange.take(event.peer, s, i))
                    || self.remaining[s] == 0
                    || self.source[s][i].is_some()
                    || cached_bytes(&self.cache, s, i).is_some()
                {
                    unused += 1;
                    continue;
                }
                // Keep the missing bit in the assembly mask. Only the normal
                // stripe root check can promote a reply into a verified input.
                self.source[s][i] = Some(record[3..].to_vec());
                routes.trace.record(33, Some(event.peer), s, record[2], 0);
                self.remaining[s] -= 1;
                self.left -= 1;
                if self.remaining[s] == 0 {
                    self.decode(s, &routes.trace);
                    self.cancel(routes, s);
                }
            }
            if unused > 0 {
                routes.trace.record(34, Some(event.peer), 0, 0, unused);
            }
            return;
        }
        if event.kind != SYMBOLS {
            if event.peer != self.owner {
                routes.request(&event, j, &self.saved);
            }
            return;
        }
        for p in event.body().chunks_exact(record_size()) {
            let tag = u16::from_le_bytes([p[0], p[1]]);
            let s = usize::from(tag & 511);
            let targets = (tag >> 9) as u8;
            let no_forward = p[2] & NO_FORWARD != 0;
            if no_forward && event.peer != self.owner {
                continue;
            }
            let i = usize::from(p[2] & !NO_FORWARD);
            let direct = event.peer == self.owner && !no_forward;
            if s >= self.parity_roots.len() || i >= r() {
                continue;
            }
            let bit = 1u128 << i;
            let transit = targets != 0;
            if transit && (event.peer == self.owner || !routes.transit_allowed(j, s, bit, targets))
            {
                continue;
            }
            // A direct seed or transit delivery may serve peers after our local decode.
            if !transit
                && self.remaining.get(s) == Some(&0)
                && (!direct || !routes.can_forward(self.owner, s, i as u8))
            {
                continue;
            }
            if !transit && self.seen[s] & bit != 0 && (!direct || self.direct[s] & bit != 0) {
                continue;
            }
            let data = &p[3..3 + WIDTH];
            if !codec::verify(s, i, r(), data, &p[3 + WIDTH..], self.parity_roots[s]) {
                continue;
            }
            routes
                .trace
                .record(5, Some(event.peer), s, i as u8, u64::from(direct));
            if transit {
                routes.redistribute(j, s, targets, p);
            }
            if direct {
                self.direct[s] |= bit;
                let packet: Packet = p.into();
                self.saved.push(packet.clone());
                routes.relay(self.owner, s, packet);
            }
            if self.seen[s] & bit != 0 {
                continue;
            }
            self.seen[s] |= bit;
            if self.remaining.is_empty() {
                self.parity[s][i] = Some(data.to_vec());
                continue;
            }
            if self.remaining[s] == 0 {
                continue;
            }
            self.parity[s][i] = Some(data.to_vec());
            self.remaining[s] -= 1;
            self.left -= 1;
            if self.remaining[s] == 0 {
                self.decode(s, &routes.trace);
                self.cancel(routes, s);
            }
        }
    }
}

pub(super) async fn receive(
    node: &Arc<SharedNode>,
    id: block::Hash,
    links: Vec<Link>,
    mut rx: Incoming,
    announce: Event,
) -> Option<()> {
    let owner = announce.peer;
    if !links.iter().any(|p| p.id == owner && p.gen == announce.gen) {
        return None;
    }
    let (envelope, descriptor) = codec::sections::Descriptor::split(announce.body())?;
    let header_frame = Frame {
        message_type: message_type::HEADER_META,
        flags: 0,
        payload: envelope.to_vec(),
    };
    let Bpv1Message::HeaderMeta {
        header,
        binding,
        coding: c,
        part_root,
        proposer_node,
        compact: None,
    } = decode_frame(&header_frame).ok()?
    else {
        return None;
    };
    if proposer_node != owner
        || c.codec_id != PROFILE
        || descriptor.root() != part_root
        || !(2..=super::super::super::compact::MAX_AFTER_COINBASE + 1).contains(&c.tx_count)
        || c.part_bytes != WIDTH as u32
        || c.k != 64
        || c.n != (K + r()) as u32
        || !(1..=512).contains(&c.stripes)
        || c.body_bytes > node.profile.max_block_bytes
    {
        return None;
    }
    let count = crate::zakura::wire_codec::compact_size_len(c.tx_count as usize);
    if c.body_bytes + (header.len() + binding.coinbase.len() + count) as u64
        > node.profile.max_block_bytes
    {
        return None;
    }
    let header_bytes = header;
    let header = parse_header(&header_bytes)?;
    if header.hash() != id {
        return None;
    }
    node.reached(id, Stage::Metadata, Some(owner));
    let work = WorkId(node.parity.work.fetch_add(1, Ordering::Relaxed) | (1 << 63));
    let HeaderAdmissionResult::Admitted { height, .. } = node
        .header_admission
        .admit(Arc::new(header.clone()), owner, announce.gen, work)
        .await
    else {
        return None;
    };
    node.reached(id, Stage::HeaderChecked, None);
    let (coinbase, key) = verify_binding(
        &node.network,
        Height(height),
        &header,
        &binding,
        c.tx_count,
        MetaForm::Parity,
    )
    .ok()?;
    if key != binding_hash(node.chain_id, owner, c, part_root) {
        return None;
    }
    node.reached(id, Stage::Authenticated, None);
    if !node.fallback.claim(id, Instant::now() + TTL) {
        return None;
    }
    let mut claim = Claim(node, id, ClaimRelease::Fallback);
    let pause = node.tx_pause.begin(header.previous_block_hash, id);
    tracing::info!(block_id=%id,version=4,"bpv1_parity_admitted");
    node.reached(id, Stage::Admitted, None);
    let len = c.stripes as usize;
    let lease = node
        .memory
        .lease((len * r() * WIDTH * 5 + 16 * 1024 * 1024) as u64)?;
    let mut routes = Routes::new(node, id, links, len, None);
    routes.subscribe(owner);
    routes.send(owner, EARLY, &[]);
    node.reached(id, Stage::Subscribed, None);
    let wait = Instant::now();
    let mut recovery = Recovery::pending(len, owner);
    let accept_roots = |routes: &Routes, event: Event| {
        routes.index(&event)?;
        let roots = descriptor.parity(event.body(), len)?;
        routes
            .trace
            .record(54, Some(owner), len, 0, wait.elapsed().as_micros() as u64);
        Some(roots)
    };
    // Both section slots are independent of the symbol queue. Do not remove
    // buffered symbols until authenticated parity roots are available.
    let meta = loop {
        zakura_rt::select! {
            biased;
            result=&mut rx.roots, if recovery.parity_roots.is_empty() => {
                recovery.parity_roots = accept_roots(&routes, result.ok()?)?;
            }
            result=&mut rx.metadata=>break result.ok()?,
            event=rx.control.recv()=>recovery.handle(&mut routes,event?),
            event=rx.symbols.recv(), if !recovery.parity_roots.is_empty()=>recovery.handle(&mut routes,event?),
        }
    };
    routes
        .trace
        .record(20, Some(owner), 0, 0, wait.elapsed().as_micros() as u64);
    let parse = Instant::now();
    routes.index(&meta)?;
    let Some((layout, source_roots)) = descriptor.metadata(
        meta.body(),
        len,
        usize::try_from(c.tx_count.checked_sub(1)?).ok()?,
        usize::try_from(c.body_bytes).ok()?,
        r(),
    ) else {
        routes
            .trace
            .record(55, Some(owner), 0, 0, recovery.saved.len() as u64);
        return None;
    };
    if coding(&layout) != c || (layout.hint_width != 8 && layout.hint_width != parity_hint_width())
    {
        return None;
    }
    recovery.source_roots = source_roots;
    routes
        .trace
        .record(21, None, 0, 0, parse.elapsed().as_micros() as u64);
    node.reached(id, Stage::Hints, None);
    let layout = Arc::new(layout);
    let snapshot = Instant::now();
    let pool = node.compact_snapshot();
    routes
        .trace
        .record(22, None, 0, 0, snapshot.elapsed().as_micros() as u64);
    node.reached(id, Stage::LookupStarted, None);
    let l = layout.clone();
    let (tx, mut lookup_job) = oneshot::channel();
    let hashes = recovery.source_roots.clone();
    let trace = routes.trace.clone();
    let queued = Instant::now();
    rayon::spawn(move || {
        trace.record(23, None, 0, 0, queued.elapsed().as_micros() as u64);
        let _ = tx.send(lookup(&l, &hashes, pool));
    });
    // When META wins, lookup overlaps ROOTS delivery. The lookup result alone
    // never permits decode or forwarding.
    while recovery.parity_roots.is_empty() {
        zakura_rt::select! {
            biased;
            result=&mut rx.roots => recovery.parity_roots = accept_roots(&routes, result.ok()?)?,
            event=rx.control.recv()=>recovery.handle(&mut routes,event?),
        }
    }
    if super::super::super::compact::private_switch("WAVE_LOCAL_TX") && one_tx_per_symbol(&layout) {
        recovery.exchange = local_tx::Exchange::new(id, routes.nearby(owner), len);
    }
    let (local, source, cache) = loop {
        zakura_rt::select! {
            result=&mut lookup_job=>break result.ok()?,
            event=rx.recv()=>recovery.handle(&mut routes,event?),
        }
    };
    node.reached(id, Stage::LookupFinished, None);
    let matched = local.iter().flatten().count();
    let whole = source.is_empty();
    recovery.source = source;
    recovery.cache = cache;
    let mut uncertain = vec![0u64; len];
    for (s, row) in recovery.source.iter().enumerate() {
        for (i, x) in row.iter().enumerate() {
            if x.is_none() && cached_bytes(&recovery.cache, s, i).is_none() {
                uncertain[s] |= 1 << i;
            }
        }
    }
    recovery.remaining = uncertain
        .iter()
        .map(|mask| usize::try_from(mask.count_ones()).unwrap())
        .collect();
    recovery.left = recovery.remaining.iter().sum();
    tracing::info!(block_id=%id,matched,total=local.len(),missing_parts=recovery.left,"compact_overlap");
    let need: Vec<_> = recovery.remaining.iter().map(|&n| n as u8).collect();
    let factor = trial_value("WAVE_RELAY_GRANT");
    let grant: Vec<_> = need
        .iter()
        .zip(&recovery.seen)
        .map(|(&missing, &seen)| depth(missing, seen, factor))
        .collect();
    let mut narrow = grant.iter().any(|&n| n > 0 && usize::from(n) < r());
    for (s, &mask) in uncertain.iter().enumerate() {
        routes.trace.record(1, None, s, grant[s], mask);
    }
    routes.send(owner, NEED, &need);
    routes.send(owner, GRANT, &grant);
    node.reached(id, Stage::Demanded, Some(owner));
    if !whole {
        if matched < local.len()
            && super::super::super::compact::private_switch("WAVE_STREAM_VERIFY")
        {
            recovery.stream = node
                .verifier
                .start_stream(node.profile, id, header_bytes, binding.coinbase, c)
                .map(|handle| {
                    Arc::new(StripeStream {
                        layout: layout.clone(),
                        missing: local.iter().map(Option::is_none).collect(),
                        handle,
                        in_flight: AtomicUsize::new(0),
                        width: rayon::current_num_threads(),
                        deferred: private_switch("WAVE_DEFER_PARSE").then(Mutex::default),
                    })
                });
        }
        for s in 0..len {
            let early = recovery.remaining[s].min(recovery.seen[s].count_ones() as usize);
            recovery.remaining[s] -= early;
            recovery.left -= early;
            if recovery.remaining[s] == 0 {
                recovery.decode(s, &routes.trace);
                if early > 0 {
                    recovery.cancel(&mut routes, s);
                }
            }
        }
    }
    let local = Arc::new(local);
    if let Some(exchange) = recovery.exchange.as_mut() {
        exchange.start(&mut routes, local.clone(), &uncertain, &recovery.remaining);
    }
    let mut parsed = Vec::new();
    let mut repaired = false;
    let mut sources = vec![vec![]; if whole { 0 } else { len }];
    loop {
        let mut progress = Instant::now();
        while recovery.left > 0 {
            let gap = if repaired {
                Duration::from_secs(3)
            } else if routes.subscribed() && recovery.left <= len {
                // Hedge the tail after eight missed 5 ms local round trips.
                Duration::from_millis(40)
            } else {
                Duration::from_millis(500)
            };
            // Release all unseen alternatives at the tail or after two missed
            // local (5 ms) round trips. Keep the original repair deadline.
            let widen = Duration::from_millis(10);
            if narrow && (recovery.left <= len || progress.elapsed() >= widen) {
                let all: Vec<_> = recovery
                    .remaining
                    .iter()
                    .map(|&n| {
                        if n == 0 {
                            0
                        } else {
                            u8::try_from(r()).expect("seven-bit index")
                        }
                    })
                    .collect();
                routes.send(owner, GRANT, &all);
                routes.trace.record(47, None, 0, 0, recovery.left as u64);
                narrow = false;
            }
            let before = recovery.left;
            let next = if narrow { widen } else { gap };
            match time::timeout(
                next.saturating_sub(progress.elapsed()),
                recovery.next(&mut routes, &mut rx),
            )
            .await
            {
                Ok(Some(event)) => {
                    recovery.handle(&mut routes, event);
                    if recovery.left < before {
                        progress = Instant::now();
                    }
                    if progress.elapsed() < gap {
                        continue;
                    }
                }
                Err(_) if narrow => continue,
                _ => {}
            }
            if !repaired {
                routes
                    .trace
                    .record(43, Some(owner), 0, 0, recovery.left as u64);
                recovery.repair(&routes);
                repaired = true;
                progress = Instant::now();
            } else {
                return None;
            }
        }
        if let Some(exchange) = recovery.exchange.as_mut() {
            exchange.end_requests();
        }
        let mut failed = Vec::new();
        for s in 0..recovery.jobs.len() {
            let Some(result) = recovery.jobs[s].take() else {
                continue;
            };
            if let Some((row, recovered)) =
                recovery.finish_decode(&mut routes, &mut rx, result).await?
            {
                sources[s] = row;
                if !recovered.is_empty() {
                    parsed.push(recovered);
                }
            } else if repaired {
                return None;
            } else {
                failed.push(s);
            }
        }
        // Keep failed stripes closed until every decode finishes. Otherwise
        // late ordinary symbols could start new jobs during collection.
        for s in failed {
            recovery.source[s] = vec![None; K];
            recovery.parity[s] = vec![None; r()];
            recovery.seen[s] = 0;
            recovery.remaining[s] = K;
            recovery.left += K;
            uncertain[s] = u64::MAX;
        }
        if recovery.left == 0 {
            break;
        }
        recovery.repair(&routes);
        repaired = true;
    }
    node.reached(id, Stage::LastPart, None);
    let assembly = task::spawn_blocking(move || {
        assemble(
            &layout,
            Arc::unwrap_or_clone(local),
            uncertain,
            sources,
            coinbase,
            parsed,
        )
    });
    let transactions = if routes.subscribed() || recovery.exchange.is_some() {
        zakura_rt::pin!(assembly);
        loop {
            zakura_rt::select! {
                biased;
                result=&mut assembly=>break result.ok()??,
                event=rx.recv()=>recovery.handle(&mut routes,event?),
            }
        }
    } else {
        assembly.await.ok()??
    };
    routes.trace.record(24, None, 0, 0, 0);
    if let Some(pause) = pause {
        pause.release("reconstructed");
    }
    if let Some(stream) = recovery.stream.take() {
        stream.handle.publish_partial().await;
    }
    trace_assembled(id);
    tracing::info!(block_id=%id,missing=need.iter().map(|&x|x as usize).sum::<usize>(),"compact_pool_submit");
    let owned = node.body_store.admit_from_mempool(header, transactions);
    let verify = node.verify_block(work, id, owned);
    zakura_rt::pin!(verify);
    let verdict = loop {
        zakura_rt::select! {
            result=&mut verify=>break result,
            event=rx.recv()=>recovery.handle(&mut routes,event?),
        }
    };
    routes.trace.record(
        25,
        None,
        rx.batches.min(65535),
        rx.batch_limit as u8,
        rx.frames as u64,
    );
    node.reached(id, Stage::Verdict, None);
    if !matches!(verdict, VerifierVerdict::Valid | VerifierVerdict::Duplicate) {
        return None;
    }
    claim.2 = ClaimRelease::Committed;
    drop(claim);
    routes.send(owner, FINISH, &[]);
    while !routes.done(owner) {
        let Ok(Some(event)) = time::timeout(Duration::from_secs(2), rx.recv()).await else {
            break;
        };
        recovery.handle(&mut routes, event);
    }
    drop(lease);
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::bpv1::{
        fuzz::chain::{committed_coinbase, v6_tx},
        test_support::node_id,
    };

    #[tokio::test]
    async fn blocked_decode_still_forwards_seeds_and_applies_cancellation() {
        let (mut routes, mut next_copy) = transmit::forwarding_fixture();
        let (ctl, control) = mpsc::channel(1);
        let (data, symbols) = mpsc::channel(2);
        let mut rx = Incoming {
            control,
            symbols,
            metadata: oneshot::channel().1,
            roots: oneshot::channel().1,
            batch: Vec::new(),
            batch_limit: 1,
            batches: 0,
            frames: 0,
        };
        let source = vec![Some(vec![7; WIDTH]); K];
        let mut roots = Vec::new();
        let mut packets = Vec::new();
        for s in 0..2 {
            let stripe = Stripe::encode(s, &source, r());
            roots.push((stripe.source, stripe.tree[1]));
            let mut payload = vec![u8::try_from(s).unwrap(), 0, 0];
            payload.extend_from_slice(&stripe.parity[0]);
            stripe.append_proof(0, &mut payload);
            packets.push(Event {
                peer: node_id(1),
                gen: 0,
                kind: SYMBOLS,
                bytes: frame(block::Hash([0; 32]), SYMBOLS, &payload).payload,
            });
        }
        let mut recovery = Recovery::new(vec![source.clone(), source], roots, node_id(1));
        let (done, job) = oneshot::channel();
        let mut wait = Box::pin(recovery.finish_decode(&mut routes, &mut rx, job));
        let cancel = Event {
            peer: node_id(2),
            gen: 0,
            kind: CANCEL_MAP,
            bytes: frame(block::Hash([0; 32]), CANCEL_MAP, &[1]).payload,
        };
        assert!(ctl.try_send(cancel).is_ok());
        assert!(futures::poll!(&mut wait).is_pending());
        for packet in packets {
            assert!(data.try_send(packet).is_ok());
        }
        assert!(futures::poll!(&mut wait).is_pending());
        assert_eq!(next_copy(), Some((1, 0)));
        assert_eq!(next_copy(), None);
        assert!(done.send(None).is_ok());
        assert!(wait.await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn full_batch_and_final_bit_flush_once_to_all() {
        let (mut routes, mut producer, mut relay) = transmit::control_fixture(33);
        let mut recovery = Recovery::new(vec![], vec![([0; 32], [0; 32]); 33], node_id(1));
        recovery.left = 1;
        for s in 0..31 {
            recovery.cancel(&mut routes, s);
        }
        assert!(producer.try_recv().is_err() && relay.try_recv().is_err());
        recovery.cancel(&mut routes, 31);
        for rx in [&mut producer, &mut relay] {
            assert_eq!(
                &rx.try_recv().unwrap().payload[33..],
                &[255, 255, 255, 255, 0]
            );
        }
        recovery.left = 0;
        recovery.cancel(&mut routes, 32);
        recovery.cancel(&mut routes, 32);
        for rx in [&mut producer, &mut relay] {
            assert_eq!(
                &rx.try_recv().unwrap().payload[33..],
                &[255, 255, 255, 255, 1]
            );
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_timer_flushes_all_suppliers_even_without_more_symbols() {
        let (mut routes, mut producer, mut relay) = transmit::control_fixture(33);
        let (control_tx, control) = mpsc::channel(1);
        let (_data, symbols) = mpsc::channel(1);
        let (_meta, metadata) = oneshot::channel();
        let mut rx = Incoming {
            control,
            symbols,
            metadata,
            roots: oneshot::channel().1,
            batch: Vec::new(),
            batch_limit: 1,
            batches: 0,
            frames: 0,
        };
        let mut recovery = Recovery::new(vec![], vec![([0; 32], [0; 32]); 33], node_id(1));
        recovery.left = 32;
        recovery.cancel(&mut routes, 0);
        tokio::time::advance(Duration::from_millis(9)).await;
        recovery.cancel(&mut routes, 1);
        {
            let mut next = Box::pin(recovery.next(&mut routes, &mut rx));
            assert!(futures::poll!(&mut next).is_pending());
            assert!(producer.try_recv().is_err());
            tokio::time::advance(Duration::from_millis(1)).await;
            assert!(futures::poll!(&mut next).is_pending());
            assert_eq!(
                &producer.try_recv().unwrap().payload[33..],
                &[3, 0, 0, 0, 0]
            );
            assert_eq!(&relay.try_recv().unwrap().payload[33..], &[3, 0, 0, 0, 0]);
            tokio::time::advance(Duration::from_millis(20)).await;
            assert!(futures::poll!(&mut next).is_pending());
            assert!(producer.try_recv().is_err());
            drop(control_tx);
            assert!(next.await.is_none());
        }
        for s in 2..32 {
            recovery.cancel(&mut routes, s);
        }
        assert!(relay.try_recv().is_err());
        assert!(producer.try_recv().is_err());
        recovery.left = 0;
        recovery.cancel(&mut routes, 32);
        for r in [&mut producer, &mut relay] {
            assert_eq!(
                &r.try_recv().unwrap().payload[33..],
                &[255, 255, 255, 255, 1]
            );
        }
        // A failed tentative decode still requests every missing index directly.
        recovery.remaining = vec![0; 33];
        recovery.remaining[32] = K;
        recovery.repair(&routes);
        let repair = producer.try_recv().unwrap();
        assert_eq!(repair.payload[32], REPAIR);
        assert_eq!(&repair.payload[33 + 32 * 8..], &[255; 8]);
        assert!(relay.try_recv().is_err());
    }

    #[tokio::test]
    async fn local_tx_requires_a_request_and_mixed_stripe_authentication() {
        let id = block::Hash([0; 32]);
        let original = vec![Some(vec![7; WIDTH]); K];
        let stripe = Stripe::encode(0, &original, r());
        let last = r() - 1;
        for corrupt in [false, true] {
            let (mut routes, mut owner, mut peer) = transmit::control_fixture(1);
            let mut source = original.clone();
            source[0] = None;
            source[1] = None;
            let mut r = Recovery::new(
                vec![source],
                vec![(stripe.source, stripe.tree[1])],
                node_id(1),
            );
            let mut exchange = local_tx::Exchange::new(id, vec![node_id(2)], 1).unwrap();
            exchange.start(&mut routes, Arc::new(vec![None; K]), &[3], &[2]);
            r.exchange = Some(exchange);
            let event = |kind, body: &[u8]| Event {
                peer: node_id(2),
                gen: 0,
                kind,
                bytes: frame(id, kind, body).payload,
            };
            let mut data = vec![0; 3];
            data.resize(local_tx::SIZE, 7);
            data[3] ^= u8::from(corrupt);
            r.handle(&mut routes, event(TX_DATA, &data));
            assert_eq!(r.left, 2);
            r.handle(&mut routes, event(TX_HAVE, &1u64.to_le_bytes()));
            assert_eq!(peer.try_recv().unwrap().payload[32], TX_WANT);
            r.handle(&mut routes, event(TX_DATA, &data));
            r.handle(&mut routes, event(TX_DATA, &data));
            assert_eq!(r.left, 1);
            let mut parity = vec![0, 0, u8::try_from(last).unwrap()];
            parity.extend_from_slice(&stripe.parity[last]);
            stripe.append_proof(last, &mut parity);
            r.handle(&mut routes, event(SYMBOLS, &parity));
            assert_eq!(r.left, 0);
            let result = r.jobs[0].take().unwrap().await.unwrap();
            assert_eq!(owner.try_recv().unwrap().payload[32], CANCEL_MAP);
            if corrupt {
                assert!(result.is_none());
            } else {
                assert_eq!(result.unwrap().0, original);
            }
        }
    }

    #[test]
    fn lookup_places_hits_misses_and_padding_in_stripe_order() {
        use zakura_chain::transaction::VerifiedUnminedTx;
        use zakura_node_services::mempool::port::{ChainTip, ChangeSeq, PoolSnapshot};

        let txs: Vec<UnminedTx> = (1..=65)
            .map(|tag| v6_tx(Height(20), tag, 1000, &[0x51; 7900]).into())
            .collect();
        let hints = txs
            .iter()
            .map(|tx| (tx.size(), TxHint::from(tx.id()).0))
            .collect();
        let layout = Layout::new(K, K, hints, 65 * WIDTH).unwrap();
        assert!(one_tx_per_symbol(&layout));
        assert_eq!(layout.stripes, 2);
        let pool = |missing: Option<usize>| {
            let tip = ChainTip {
                height: Height(19),
                hash: block::Hash([0; 32]),
            };
            let entries = txs
                .iter()
                .enumerate()
                .filter(|(i, _)| Some(*i) != missing)
                .map(|(_, tx)| {
                    VerifiedUnminedTx::new(
                        tx.clone(),
                        10_000_000i64.try_into().unwrap(),
                        0,
                        0,
                        Arc::default(),
                    )
                    .unwrap()
                })
                .collect();
            Some(Arc::new(PoolSnapshot::new(
                tip,
                ChangeSeq(0),
                entries,
                Default::default(),
            )))
        };
        let bytes: codec::Pool = txs
            .iter()
            .map(|tx| {
                (
                    TxHint::from(tx.id()).0,
                    codec::LocalTx::new(tx.transaction().zcash_serialize_to_vec().unwrap(), false),
                )
            })
            .collect();
        let mut expected = vec![layout.local(0, &bytes), layout.local(1, &bytes)];
        let mut roots: Vec<_> = expected.iter().map(codec::source_hash).collect();
        let full = pool(None);
        assert!(lookup(&layout, &roots, full.clone()).1.is_empty());
        roots[0][0] ^= 1;
        let materialized = |mut rows: Vec<Sources>, cache: Vec<codec::CachedRow>| {
            for (s, row) in rows.iter_mut().enumerate() {
                for (i, x) in row.iter_mut().enumerate() {
                    if x.is_none() {
                        *x = cached_bytes(&cache, s, i).map(<[u8]>::to_vec);
                    }
                }
            }
            rows
        };
        let (_, rows, cache) = lookup(&layout, &roots, full);
        assert_eq!(materialized(rows, cache), expected);
        roots[0][0] ^= 1;
        let (hits, source, cache) = lookup(&layout, &roots, pool(Some(63)));
        assert!(hits[63].is_none());
        expected[1][31] = None;
        assert_eq!(materialized(source.clone(), cache.clone()), expected);

        // The original snapshot has dropped. A borrowed hit must survive until
        // recovery finishes and assembly consumes authenticated transactions.
        let mut held = vec![None; r()];
        expected[1][31] = layout.local(1, &bytes)[31].take();
        let stripe = Stripe::encode(1, &expected[1], r());
        held[19] = Some(stripe.parity[19].clone());
        let mut rows = source;
        let mut cache = cache;
        let cached = cache.get_mut(1).map(std::mem::take).unwrap_or_default();
        rows[1] = codec::recover_cached(
            1,
            std::mem::take(&mut rows[1]),
            &held,
            (stripe.source, stripe.tree[1]),
            cached,
        )
        .unwrap();
        let mut assembled = hits;
        let uncertain = [0, 1 << 31];
        let mut bad = rows.clone();
        bad[1][31].as_mut().unwrap()[WIDTH - 1] = 1;
        assert!(assemble_aligned(&layout, &mut assembled, &uncertain, bad, vec![]).is_none());
        assemble_aligned(&layout, &mut assembled, &uncertain, rows, vec![]).unwrap();
        assert_eq!(
            assembled.into_iter().collect::<Option<Vec<_>>>().unwrap(),
            txs
        );
    }

    #[tokio::test]
    async fn recovered_row_streams_only_authenticated_misses_before_assembly() {
        use crate::zakura::bpv1::PortFuture;
        use zakura_chain::block::Header;

        struct Capture(
            Mutex<Vec<UnminedTx>>,
            mpsc::Sender<Box<dyn FnOnce() + Send>>,
        );
        impl BlockStreamHandle for Capture {
            fn schedule_parse(&self, job: Box<dyn FnOnce() + Send>) {
                assert!(self.1.try_send(job).is_ok());
            }
            fn push_recovered(&self, txs: Vec<UnminedTx>) {
                self.0.lock().unwrap().extend(txs);
            }
            fn push_source(&self, _: usize, _: Arc<[u8]>) {
                unreachable!()
            }
            fn push_stripe(&self, _: usize, _: Vec<Arc<[u8]>>) {
                unreachable!()
            }
            fn finish(
                &self,
                _: Vec<Vec<Arc<[u8]>>>,
            ) -> PortFuture<'_, Option<(Header, Vec<UnminedTx>)>> {
                unreachable!()
            }
            fn publish_partial(&self) -> PortFuture<'_, ()> {
                unreachable!()
            }
            fn abort(&self) {
                unreachable!()
            }
        }

        let height = Height(20);
        let txs: Vec<UnminedTx> = (1..=65)
            .map(|tag| v6_tx(height, tag, 1000, &[0x51; 7900]).into())
            .collect();
        let hints = txs
            .iter()
            .map(|tx| (tx.size(), TxHint::from(tx.id()).0))
            .collect();
        let layout = Arc::new(Layout::new(K, K, hints, 65 * WIDTH).unwrap());
        assert_eq!(layout.stripes, 2);
        let mut local: Vec<_> = txs.iter().cloned().map(Some).collect();
        let mut rows: Vec<Sources> = (0..2)
            .map(|s| {
                (0..K)
                    .map(|i| {
                        let mut buf = Vec::new();
                        write_symbol(&local, s + i * 2, &mut buf)?;
                        Some(buf)
                    })
                    .collect()
            })
            .collect();
        let stripe = Stripe::encode(1, &rows[1], r());
        rows[1][31] = None;
        local[63] = None;
        let (parser, mut jobs) = mpsc::channel(1);
        let capture = Arc::new(Capture(Mutex::default(), parser));
        let mut recovery = Recovery::new(
            rows,
            vec![([0; 32], [0; 32]), (stripe.source, stripe.tree[1])],
            node_id(1),
        );
        recovery.stream = Some(Arc::new(StripeStream {
            layout: layout.clone(),
            missing: local.iter().map(Option::is_none).collect(),
            handle: capture.clone(),
            in_flight: AtomicUsize::new(0),
            width: 1,
            deferred: None,
        }));
        recovery.parity[1][0] = Some(stripe.parity[0].clone());
        let saved = recovery.source[1].clone();
        recovery.source_roots[1][0] ^= 1;
        recovery.decode(1, &Trace::default());
        assert!(recovery.jobs[1].take().unwrap().await.unwrap().is_none());
        assert!(capture.0.lock().unwrap().is_empty());
        recovery.source_roots[1][0] ^= 1;
        recovery.source[1] = saved;
        recovery.parity[1] = vec![None; r()];
        recovery.parity[1][0] = Some(stripe.parity[0].clone());
        recovery.decode(1, &Trace::default());
        let stream = recovery.stream.clone().unwrap();
        let queued = jobs.recv().await.unwrap();
        // Refill the one-slot budget before the parser gets a worker.
        stream.start_decode();
        queued();
        let (row, parsed) = recovery.jobs[1].take().unwrap().await.unwrap().unwrap();
        assert!(parsed.is_empty());
        assert!(capture.0.lock().unwrap().is_empty());

        // With an outstanding decode, another row goes straight to assembly.
        stream.start_decode();
        let (send, recv) = oneshot::channel();
        stream.clone().complete(1, Some(row), send);
        assert!(jobs.try_recv().is_err());
        let (row, parsed) = recv.await.unwrap().unwrap();
        assert!(parsed.is_empty());
        assert_eq!(stream.in_flight.load(Ordering::Relaxed), 1);

        // Finish the remaining decode. The parser can now use the spare slot.
        let (send, recv) = oneshot::channel();
        stream.clone().complete(1, Some(row), send);
        jobs.recv().await.unwrap()();
        let (row, parsed) = recv.await.unwrap().unwrap();
        assert_eq!(stream.in_flight.load(Ordering::Relaxed), 0);
        assert_eq!(capture.0.lock().unwrap().as_slice(), &txs[63..64]);
        let streamed = parsed[0].1.transaction().clone();
        recovery.source[1] = row;
        let out = assemble(
            &layout,
            local,
            vec![0, 1 << 31],
            recovery.source,
            committed_coinbase(height, &[0x6a]),
            vec![parsed],
        )
        .unwrap();
        assert_eq!(&out[1..], txs);
        assert!(Arc::ptr_eq(&streamed, out[64].transaction()));

        // A second completed decode can let a parked row use the slot.
        let deferred = Arc::new(StripeStream {
            layout: layout.clone(),
            missing: vec![false; txs.len()],
            handle: capture.clone(),
            in_flight: AtomicUsize::new(2),
            width: 1,
            deferred: Some(Mutex::default()),
        });
        let (send, parked) = oneshot::channel();
        deferred.clone().complete(1, Some(vec![]), send);
        assert!(jobs.try_recv().is_err());
        let (send, failed) = oneshot::channel();
        deferred.clone().complete(0, None, send);
        assert!(failed.await.unwrap().is_none());
        jobs.recv().await.unwrap()();
        assert!(parked.await.unwrap().is_some());
        assert_eq!(deferred.in_flight.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn assembly_reuses_only_confirmed_symbols_and_rechecks_hints() {
        let height = Height(20);
        let cb = committed_coinbase(height, &[0x6a]);
        let txs: Vec<UnminedTx> = [8000, 100, 210, 9500]
            .into_iter()
            .enumerate()
            .map(|(i, len)| v6_tx(height, i as u8 + 1, 1000, &vec![0x51; len]).into())
            .collect();
        let hints = txs
            .iter()
            .map(|tx| (tx.size(), TxHint::from(tx.id()).0))
            .collect();
        let mut layout = Layout::new(K, K, hints, 32_000).unwrap();
        assert!(!one_tx_per_symbol(&layout));
        let bytes: codec::Pool = txs
            .iter()
            .map(|tx| {
                (
                    TxHint::from(tx.id()).0,
                    codec::LocalTx::new(tx.transaction().zcash_serialize_to_vec().unwrap(), true),
                )
            })
            .collect();
        let source = vec![layout.local(0, &bytes)];
        let mut known: Vec<_> = txs.iter().cloned().map(Some).collect();
        known[1] = Some(v6_tx(height, 99, 1000, &[0x51; 100]).into());
        known[2] = None;
        known[3] = None;
        let result = assemble(
            &layout,
            known.clone(),
            vec![!1],
            source.clone(),
            cb.clone(),
            vec![],
        )
        .unwrap();
        assert_eq!(&result[1..], txs);
        assert!(Arc::ptr_eq(result[1].transaction(), txs[0].transaction()));
        let mut invalid = source.clone();
        invalid[0][K - 1].as_mut().unwrap()[0] = 1;
        assert!(assemble(
            &layout,
            known.clone(),
            vec![!1],
            invalid,
            cb.clone(),
            vec![]
        )
        .is_none());
        layout.hints[1].1[0] ^= 1;
        assert!(assemble(&layout, known, vec![!1], source, cb, vec![]).is_none());
    }

    #[test]
    fn candidate_key_binds_proposer_layout_chain_and_metadata() {
        let layout = Layout::new(K, K, vec![(7900, [1; 8])], 7900).unwrap();
        let mut c = coding(&layout);
        let key = binding_hash([1; 32], node_id(2), c, [3; 32]);
        assert_ne!(key, binding_hash([2; 32], node_id(2), c, [3; 32]));
        assert_ne!(key, binding_hash([1; 32], node_id(3), c, [3; 32]));
        assert_ne!(key, binding_hash([1; 32], node_id(2), c, [4; 32]));
        c.body_bytes += 1;
        assert_ne!(key, binding_hash([1; 32], node_id(2), c, [3; 32]));
    }

    #[test]
    fn every_missing_stripe_accepts_any_parity_index() {
        let needs: Vec<_> = (0..=64).cycle().take(512).collect();
        for n in needs {
            assert_eq!(usize::from(depth(n, 0, None)), if n == 0 { 0 } else { r() });
        }
        assert_eq!(depth(6, 0, Some(2)), 12);
        assert_eq!(depth(6, 0, Some(3)), 18);
        assert_eq!(depth(6, 0b11, Some(2)), 10);
        assert_eq!(depth(6, 1 << 63, Some(2)), 10);
        assert_eq!(depth(6, 0xff, Some(3)), 0);
        assert_eq!(usize::from(depth(64, 0, Some(3))), r());
    }
}

#[cfg(test)]
pub(super) fn replay_full_hit(
    routes: &mut Routes,
    owner: NodeId,
    roots: Roots,
    events: Vec<Event>,
) {
    let mut r = Recovery::new(Vec::new(), vec![roots], owner);
    r.remaining = vec![0];
    for event in events {
        r.handle(routes, event);
    }
    assert_eq!(r.left, 0);
    assert!(r.jobs[0].is_none());
    assert!(r.parity[0].iter().all(Option::is_none));
}

#[cfg(test)]
#[tokio::test]
async fn authenticated_forward_reaches_subscriber_while_meta_is_delayed() {
    use crate::zakura::bpv1::test_support::node_id;
    let source: Sources = (0..K).map(|_| Some(vec![1; WIDTH])).collect();
    let stripe = Stripe::encode(0, &source, r());
    let layout = Layout::new(K, r(), vec![(WIDTH, [7; 8]); K], K * WIDTH).unwrap();
    let sections =
        codec::sections::Sections::new(&layout, std::slice::from_ref(&stripe), 6).unwrap();
    let owner = node_id(1);
    let id = block::Hash([0; 32]);
    let evt = |peer, kind, data: &[u8]| Event {
        peer,
        gen: 0,
        kind,
        bytes: frame(id, kind, data).payload,
    };
    let (mut routes, mut forwarded) = transmit::section_forwarding_fixture();
    let mut importer = Recovery::pending(1, owner);
    importer.parity_roots = sections.descriptor.parity(&sections.parity, 1).unwrap();
    importer.handle(&mut routes, evt(node_id(2), EARLY, &[]));
    let mut data = vec![0, 0, 3];
    data.extend(&stripe.parity[3]);
    stripe.append_proof(3, &mut data);
    data[4] ^= 1;
    importer.handle(&mut routes, evt(owner, SYMBOLS, &data));
    assert!(importer.saved.is_empty());
    data[4] ^= 1;
    importer.handle(&mut routes, evt(owner, SYMBOLS, &data));
    let received = time::timeout(Duration::from_secs(1), forwarded.recv())
        .await
        .unwrap()
        .unwrap();
    let (mut downstream, _, _) = transmit::control_fixture(1);
    let mut subscriber = Recovery::pending(1, node_id(3));
    subscriber.parity_roots = importer.parity_roots.clone();
    subscriber.handle(
        &mut downstream,
        Event {
            peer: node_id(1),
            gen: 0,
            kind: SYMBOLS,
            bytes: received.payload,
        },
    );
    assert_eq!(subscriber.seen[0], 1 << 3);
    assert!(subscriber.saved.is_empty());
    assert!(importer.source_roots.is_empty());
    let (decoded, roots) = sections
        .descriptor
        .metadata(&sections.metadata, 1, K, K * WIDTH, r())
        .unwrap();
    assert_eq!(decoded.stripes, 1);
    assert_eq!(roots, vec![stripe.source]);
}
