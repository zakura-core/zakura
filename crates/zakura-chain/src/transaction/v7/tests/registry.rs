//! The registry is the one source of which pairs decode, where, and with which value
//! pool delta.

use super::super::{deltas::PoolDeltas, registry::BundleKind};

#[test]
fn registered_pairs_round_trip_in_type_order() {
    for kind in BundleKind::ALL {
        let expected = kind.is_registered().then_some(kind);
        assert_eq!(BundleKind::of(kind.id()), expected, "{kind:?}");
    }
    assert_eq!(
        BundleKind::PqTransparent.is_registered(),
        cfg!(feature = "pq"),
        "the PQ transparent bundle decodes exactly with the `pq` feature"
    );
    // The map entry cap counts bundle types, so it relies on one pair per type.
    assert!(
        BundleKind::ALL
            .windows(2)
            .all(|pair| pair[0].id().0 < pair[1].id().0),
        "the registry has one pair per type, in type order"
    );
    for unregistered in [(8, 0), (7, 1), (0, 1), (5, 1), (u32::MAX, 0)] {
        assert_eq!(BundleKind::of(unregistered), None, "{unregistered:?}");
    }
}

#[test]
fn each_bundle_has_its_own_delta_field() {
    for (index, bundle) in BundleKind::ALL.into_iter().enumerate() {
        let mut deltas = PoolDeltas::default();
        let value = i64::try_from(index + 1).expect("few bundles");
        *deltas.get_mut(bundle) = value.try_into().expect("in range");
        let nonzero = deltas.nonzero();
        assert_eq!(nonzero.len(), 1, "{bundle:?}");
        assert_eq!(nonzero[0].0, bundle);
        assert_eq!(i64::from(nonzero[0].1), value);
    }
}
