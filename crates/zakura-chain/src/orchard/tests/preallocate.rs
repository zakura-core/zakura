//! Tests for trusted preallocation during deserialization.

use crate::{
    orchard::{
        shielded_data::{ACTION_SIZE, AUTHORIZED_ACTION_SIZE},
        AuthorizedAction,
    },
    serialization::{arbitrary::serialized_sizes_at_allocation_limit, ZcashSerialize},
    transaction::MAX_TRANSACTION_BYTES,
};

use proptest::{prelude::*, proptest};

proptest! {
    /// Confirm that each `AuthorizedAction` takes exactly AUTHORIZED_ACTION_SIZE
    /// bytes when serialized.
    #[test]
    fn authorized_action_size_is_small_enough(authorized_action in <AuthorizedAction>::arbitrary_with(())) {
        let (action, spend_auth_sig) = authorized_action.into_parts();
        let mut serialized_len = action.zcash_serialize_to_vec().expect("Serialization to vec must succeed").len();
        serialized_len += spend_auth_sig.zcash_serialize_to_vec().expect("Serialization to vec must succeed").len();
        prop_assert!(serialized_len as u64 == AUTHORIZED_ACTION_SIZE)
    }

    /// Verify trusted preallocation for `AuthorizedAction` and its split fields
    #[test]
    fn authorized_action_max_allocation_is_big_enough(authorized_action in <AuthorizedAction>::arbitrary_with(())) {
        let (action, spend_auth_sig) = authorized_action.into_parts();

        let (smallest_disallowed_serialized_len, largest_allowed_serialized_len) =
            serialized_sizes_at_allocation_limit(action);

        // Calculate the actual size of all required Action fields
        prop_assert!((smallest_disallowed_serialized_len as u64)/ACTION_SIZE*AUTHORIZED_ACTION_SIZE >= MAX_TRANSACTION_BYTES);
        prop_assert!((largest_allowed_serialized_len as u64)/ACTION_SIZE*AUTHORIZED_ACTION_SIZE <= MAX_TRANSACTION_BYTES);

        // Check the serialization limits for `Action`
        prop_assert!((largest_allowed_serialized_len as u64) <= MAX_TRANSACTION_BYTES);

        let (_, largest_allowed_serialized_len) =
            serialized_sizes_at_allocation_limit(spend_auth_sig);

        // Check the serialization limits for `Signature::<SpendAuth>`
        prop_assert!((largest_allowed_serialized_len as u64) <= MAX_TRANSACTION_BYTES);
    }
}
