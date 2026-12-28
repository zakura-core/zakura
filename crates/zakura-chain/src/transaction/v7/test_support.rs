//! Diagnostic serialization for generated transactions. Standard bundles keep
//! their original shape. JoinSplits omit the signed buffers and pair index.

use serde::{ser::SerializeStruct, Serialize, Serializer};

use super::{JoinSplit, OrchardKeySwitch, PoolBundle, SaplingWithdrawal};

impl<S: Serialize, R: Serialize> Serialize for PoolBundle<S, R> {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        match self {
            Self::Standard(data) => data.serialize(serializer),
            Self::PqShielded(data) => data.serialize(serializer),
        }
    }
}

impl Serialize for SaplingWithdrawal {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        let mut fields = serializer.serialize_struct("SaplingWithdrawal", 3)?;
        fields.serialize_field("anchor", &self.anchor())?;
        fields.serialize_field("nullifiers", &self.nullifiers)?;
        fields.serialize_field("balance", &self.balance)?;
        fields.end()
    }
}

impl Serialize for OrchardKeySwitch {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        let mut fields = serializer.serialize_struct("OrchardKeySwitch", 3)?;
        fields.serialize_field("anchor", &self.anchor())?;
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
