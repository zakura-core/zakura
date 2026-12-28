//! The registry is the one source of which pairs decode, where, and with which value
//! pool delta.

use super::super::{deltas::PoolDeltas, registry::BundleKind};

#[test]
fn registered_pairs_round_trip_in_type_order() {
    for kind in BundleKind::ALL
        .into_iter()
        .chain(BundleKind::OTHER_VARIANTS)
    {
        assert_eq!(BundleKind::of(kind.id()), Some(kind), "{kind:?}");
    }
    // The map entry cap counts bundle types, so it relies on one pair per type.
    assert!(
        BundleKind::ALL
            .windows(2)
            .all(|pair| pair[0].id().0 < pair[1].id().0),
        "the registry has one pair per type, in type order"
    );
    // Type 7 carried post-quantum (PQ) inputs and outputs before they moved into the
    // transparent bundle. It is unregistered in every build.
    for unregistered in [
        (7, 0),
        (8, 0),
        (7, 1),
        (0, 1),
        (4, 2),
        (5, 1),
        (4, 3),
        (4, 4),
        // The Orchard key switch identifier before Common moved it to (3, 1).
        (3, 4),
        (3, 2),
        (u32::MAX, 0),
    ] {
        assert_eq!(BundleKind::of(unregistered), None, "{unregistered:?}");
    }
}

#[test]
fn only_recovery_adds_shielded_variants() {
    assert_eq!(
        BundleKind::OTHER_VARIANTS.map(BundleKind::id),
        [(2, 1), (3, 1), (4, 1)]
    );
}

#[test]
fn each_bundle_has_its_own_delta_field() {
    for (index, bundle) in BundleKind::ALL.into_iter().enumerate() {
        let mut deltas = PoolDeltas::default();
        let value = i64::try_from(index + 1).expect("few bundles");
        *deltas.get_mut(bundle) = value.try_into().expect("in range");
        let fields = [
            deltas.unbundled.transparent,
            deltas.unbundled.coinbase,
            deltas.sapling,
            deltas.orchard,
            deltas.ironwood,
            deltas.unbundled.fee,
            deltas.unbundled.nsm,
        ];
        assert_eq!(fields.iter().filter(|amount| !amount.is_zero()).count(), 1);
        assert_eq!(i64::from(fields[index]), value, "{bundle:?}");
    }
}

#[test]
fn recovery_deltas_keep_the_selected_variant() {
    for (bytes, expected) in [
        (
            include_bytes!("sapling-one.bin").as_slice(),
            [
                BundleKind::Transparent,
                BundleKind::SaplingWithdrawal,
                BundleKind::Fee,
            ],
        ),
        (
            include_bytes!("orchard-switch.bin").as_slice(),
            [
                BundleKind::OrchardKeySwitch,
                BundleKind::IronwoodJoinSplit,
                BundleKind::Fee,
            ],
        ),
    ] {
        let tx = super::decode(bytes).unwrap();
        let view = super::super::V7Ref::of(&tx).unwrap();
        let deltas = view.value_pool_deltas();
        assert!(deltas.iter().map(|(kind, _)| *kind).eq(expected));
    }
}

#[test]
fn bundles_keep_their_names_in_messages() {
    let names: Vec<String> = BundleKind::ALL.iter().map(ToString::to_string).collect();
    assert_eq!(
        names,
        [
            "Transparent",
            "Coinbase",
            "Sapling",
            "Orchard",
            "Ironwood",
            "Fee",
            "Nsm"
        ]
    );
}
