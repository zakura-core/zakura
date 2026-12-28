//! Diagnostic serialization for generated transactions. Standard bundles keep
//! their original shape. JoinSplits omit the signed buffers and pair index.

use serde::{ser::SerializeStruct, Serialize, Serializer};

use super::{JoinSplit, PoolBundle, Withdrawal};

impl<S: Serialize, R: Serialize> Serialize for PoolBundle<S, R> {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        match self {
            Self::Standard(data) => data.serialize(serializer),
            Self::Recovery(data) => data.serialize(serializer),
        }
    }
}

impl<N: Serialize> Serialize for Withdrawal<N> {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        let mut fields = serializer.serialize_struct("Withdrawal", 3)?;
        fields.serialize_field("anchor", &self.anchor)?;
        fields.serialize_field("nullifiers", &self.nullifiers)?;
        fields.serialize_field("balance", &self.balance)?;
        fields.end()
    }
}

impl Serialize for JoinSplit {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        let mut fields = serializer.serialize_struct("JoinSplit", 2)?;
        fields.serialize_field("anchor", &self.anchor())?;
        fields.serialize_field("balance", &self.balance())?;
        fields.end()
    }
}
