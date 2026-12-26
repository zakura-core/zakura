//! Cross the wallet/node wire boundary with actual mined notes.
use super::*;
use wire_zcash_primitives::transaction::v7::{recovery::Transaction as Recovery, Header};
use zakura_chain::transaction::v7::recovery::{Candidate, VerifiedEffects};

#[tokio::test(flavor = "multi_thread")]
async fn mined_notes_authorize_both_recovery_sizes() {
    let net = network_with_upgrade(Some(ACTIVATION), Some(6));
    let wallet = Wallet::new();
    let dir = tempfile::tempdir().unwrap();
    let config = node_config(&net, dir.path(), &wallet.address());
    let node = RunningNode::start(&config, dir.path()).await;
    node.call("generate", json!([5])).await;
    let notes = wallet.notes(&node).await;
    let anchor = root(&node.recovery_tree(Height(5)).await);
    let first = recovery_input(&node, &notes[0], Height(5)).await;
    let second = recovery_input(&node, &notes[1], Height(5)).await;
    node.stop();
    let state = open_state(&config, &net).await;
    let verified = in_proof_time(move || {
        [
            authorize::<2>(&wallet, &net, first, anchor),
            authorize::<5>(&wallet, &net, second, anchor),
        ]
    });
    for effects in verified {
        state
            .clone()
            .oneshot(ReadRequest::CheckRecoverySpend(RecoverySpend::Ironwood {
                anchor: effects.anchor,
                nullifiers: effects.nullifiers,
            }))
            .await
            .expect("the root is eligible and the inputs are unspent");
    }
}

fn authorize<const N: usize>(
    wallet: &Wallet,
    net: &Network,
    (note, input): (Note, JoinSplitRecoveryInput),
    anchor: RecoveryAnchor,
) -> VerifiedEffects {
    let mut rng = rand_10::rng();
    let fvk = FullViewingKey::from(&wallet.key);
    let mut real = Some(input);
    let inputs = std::array::from_fn(|_| {
        real.take()
            .unwrap_or_else(|| JoinSplitRecoveryInput::dummy(&fvk, &mut rng))
    });
    let outputs = std::array::from_fn(|i| {
        let value = match i {
            0 => 1000,
            1 => note.value().inner() - 1000 - FEE,
            _ => 0,
        };
        (wallet.receiver(), NoteValue::from_raw(value))
    });
    let witness =
        JoinSplitRecoveryWitness::<N>::new(wallet.key, anchor, inputs, outputs, &mut rng).unwrap();
    let key = JoinSplitRecoveryKey::new().unwrap();
    let header = Header {
        consensus_branch_id: u32::from(BranchId::Nu9),
        expiry_height: 30,
    };
    let signed = Recovery::prove(
        &key,
        &witness,
        header,
        Zatoshis::from_u64(FEE).unwrap(),
        None,
        [[0; 512]; N],
        &mut rng,
    )
    .unwrap();
    let mut bytes = Vec::new();
    signed.envelope().write(&mut bytes).unwrap();
    let candidate = Candidate::decode(&bytes).unwrap();
    assert_eq!(&candidate.id().0, signed.txid().as_ref());
    assert_eq!(candidate.auth_digest().0, signed.auth_digest());
    let verified = candidate.verify(net, Height(6)).unwrap();
    assert_eq!(verified.fee, FEE);
    assert_eq!(verified.anchor.to_bytes(), anchor.to_bytes());
    assert_eq!(verified.nullifiers.len(), N);
    assert_eq!(
        verified.commitments,
        witness.statement().commitments.map(|cmx| cmx.to_bytes())
    );
    assert!(candidate.verify(&Network::Mainnet, Height(6)).is_err());
    assert!(candidate
        .verify(&Network::new_default_testnet(), Height(6))
        .is_err());
    assert!(candidate.verify(net, Height(4)).is_err());
    *bytes.last_mut().unwrap() ^= 1;
    assert!(Candidate::decode(&bytes)
        .unwrap()
        .verify(net, Height(6))
        .is_err());
    verified
}
