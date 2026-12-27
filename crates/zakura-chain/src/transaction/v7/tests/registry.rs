//! The registry is the one source of which pairs decode, where, and with which value
//! pool delta.

use super::super::{
    deltas::PoolDeltas,
    registry::{BundleKind, IronwoodVariant},
};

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
        (5, 1),
        (4, 1),
        (4, 5),
        (3, 2),
        (u32::MAX, 0),
    ] {
        assert_eq!(BundleKind::of(unregistered), None, "{unregistered:?}");
    }
}

/// The opaque payload variant of the Ironwood bundle is `(4, 2)`, another variant of the
/// Ironwood type that every map may contain, like variant 0.
#[test]
fn ironwood_opaque_payloads_are_a_second_ironwood_variant() {
    let base = BundleKind::Ironwood(IronwoodVariant::Base);
    let opaque_payloads = BundleKind::Ironwood(IronwoodVariant::OpaquePayloads);
    assert_eq!(
        BundleKind::OTHER_VARIANTS.map(BundleKind::id),
        [(4, 2), (2, 3), (3, 3), (4, 3), (3, 4), (4, 4)]
    );
    assert_eq!((base.id(), opaque_payloads.id()), ((4, 0), (4, 2)));
    assert_eq!(BundleKind::of((4, 2)), Some(opaque_payloads));
    assert_eq!(opaque_payloads.registration(), base.registration());
}

#[test]
fn each_bundle_has_its_own_delta_field() {
    for (index, bundle) in BundleKind::ALL.into_iter().enumerate() {
        let mut deltas = PoolDeltas::default();
        let value = i64::try_from(index + 1).expect("few bundles");
        *deltas.get_mut(bundle) = value.try_into().expect("in range");
        let nonzero = deltas.nonzero(BundleKind::ALL.to_vec());
        assert_eq!(nonzero.len(), 1, "{bundle:?}");
        assert_eq!(nonzero[0].0, bundle);
        assert_eq!(i64::from(nonzero[0].1), value);
    }

    // The Ironwood delta is encoded with the variant its caller names, its bundle's.
    let mut deltas = PoolDeltas::default();
    *deltas.get_mut(BundleKind::Ironwood(IronwoodVariant::Base)) = 1.try_into().expect("in range");
    for variant in [IronwoodVariant::Base, IronwoodVariant::OpaquePayloads] {
        assert_eq!(
            deltas.nonzero(vec![BundleKind::Ironwood(variant)])[0].0,
            BundleKind::Ironwood(variant)
        );
    }
}

/// Errors name bundles as they did before Ironwood had a second variant, and name the
/// opaque payload variant in their own words.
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
    assert_eq!(
        BundleKind::Ironwood(IronwoodVariant::OpaquePayloads).to_string(),
        "Ironwood with opaque payloads"
    );
}
