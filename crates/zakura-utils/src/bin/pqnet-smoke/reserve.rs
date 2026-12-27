//! Sign a faucet payment from a dedicated P2PKH reserve and return change to its owner.
use std::path::Path;

use eyre::{eyre, Result, WrapErr};
use ripemd::Ripemd160;
use secp256k1::{ecdsa, Message, SecretKey};
use sha2::{Digest, Sha256};
use zakura_chain::{
    parameters::{NetworkKind, NetworkUpgrade},
    transaction::{HashType, Transaction},
    transparent::{Address, Input, Output, Script},
};

pub(super) struct Signer(SecretKey);

impl Signer {
    pub(super) fn read(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path).wrap_err("reading faucet key file")?;
        let key = bytes
            .try_into()
            .map_err(|_| eyre!("expected a 32-byte raw key"))?;
        Ok(Self(SecretKey::from_secret_bytes(key)?))
    }

    pub(super) fn address(&self, network: NetworkKind) -> Address {
        let hash = Ripemd160::digest(Sha256::digest(self.0.public_key().serialize()));
        Address::from_pub_key_hash(network, hash.into())
    }

    pub(super) fn sign(&self, tx: &mut Transaction, previous: Output) -> Result<()> {
        let digest = tx
            .sighasher(NetworkUpgrade::Nu8, vec![previous].into(), &[])?
            .v7_transparent_sighash(HashType::ALL, 0)
            .ok_or_else(|| eyre!("missing reserve input"))?;
        let mut signature = ecdsa::sign(Message::from_digest(digest.0), &self.0)
            .serialize_der()
            .to_vec();
        signature.push(1); // SIGHASH_ALL
        let mut unlock = super::push(&signature);
        unlock.extend(super::push(&self.0.public_key().serialize()));
        let Transaction::V7Standard { inputs, .. } = tx else {
            return Err(eyre!("expected NU8 payment"));
        };
        let [Input::PrevOut { unlock_script, .. }] = inputs.as_mut_slice() else {
            return Err(eyre!("expected one reserve input"));
        };
        *unlock_script = Script::new(&unlock);
        Ok(())
    }
}
