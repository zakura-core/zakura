use zakura_chain::{block, parameters::Network};

use super::{
    validate_commitment_structure, validate_compact_target, validate_encoding_version_hash,
    validate_hash_filter, PowPolicy,
};

pub(crate) fn validate_trusted_anchor_observables(
    header: &block::Header,
    network: &Network,
    height: block::Height,
) -> Result<block::Hash, &'static str> {
    let hash =
        validate_encoding_version_hash(header).map_err(|_| "canonical header version and hash")?;
    validate_commitment_structure(header, network, height)
        .map_err(|_| "height-dependent commitment structure")?;
    let target =
        validate_compact_target(header, network).map_err(|_| "compact target and network limit")?;
    if option_env!("ZAKURA_LARGE_BLOCK_EXPERIMENT").is_some()
        && height == block::Height(0)
        && matches!(network, Network::Testnet(params)
            if params.network_name().starts_with("Kresko_large_")
                && params.genesis_hash() == hash
                && network.magic() != Network::new_default_testnet().magic())
    {
        // Kresko supplies this exact synthetic genesis to the private chain.
        header
            .solution
            .validate_shape(network)
            .map_err(|_| "Equihash solution shape")?;
        return Ok(hash);
    }
    let pow_policy =
        PowPolicy::for_network(network).map_err(|_| "authenticated proof-of-work policy")?;
    if !pow_policy.is_authenticated_custom_waiver() {
        validate_hash_filter(hash, target).map_err(|_| "header hash filter")?;
    }
    pow_policy
        .validate_solution(header)
        .map_err(|_| "Equihash solution shape or proof")?;
    Ok(hash)
}
