//! Network address types: `INET` and `CIDR` as [`IpAddr`], [`IpNet`] and [`Cidr`], and `MACADDR` /
//! `MACADDR8` as [`MacAddr`]. Each binds with its own type tag and reads back from the canonical
//! text.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

use crate::error::{Error, Result};
use crate::types::value::{FromSql, ToSql, Value};
use crate::wire::binary::{format_mac, host_bits_clear, parse_inet, parse_mac};
use crate::wire::protocol::TypeTag;

fn text<'a>(value: &'a Value, to: &str) -> Result<&'a str> {
    match value {
        Value::Text(s) => Ok(s),
        Value::Typed { text, .. } => Ok(text),
        other => Err(Error::Conversion(format!("cannot read {other:?} as {to}"))),
    }
}

/// An IP address with a network prefix length: an `INET` value such as `192.168.1.5/24` (a host
/// in its network), or the network itself. The address keeps its host bits; [`Cidr`] is the
/// network form, where they must be zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IpNet {
    addr: IpAddr,
    prefix: u8,
}

impl IpNet {
    /// `addr` with a prefix of `prefix` bits.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the prefix is longer than the address (32 bits for IPv4, 128 for
    /// IPv6).
    pub fn new(addr: IpAddr, prefix: u8) -> Result<Self> {
        let max = if addr.is_ipv4() { 32 } else { 128 };
        if prefix > max {
            return Err(Error::Conversion(format!(
                "a prefix of {prefix} bits is longer than the {max}-bit address {addr}"
            )));
        }
        Ok(Self { addr, prefix })
    }

    /// A single host: the address with its full prefix (`/32` or `/128`).
    #[must_use]
    pub fn host(addr: IpAddr) -> Self {
        let prefix = if addr.is_ipv4() { 32 } else { 128 };
        Self { addr, prefix }
    }

    /// The address, host bits included.
    #[must_use]
    pub const fn addr(&self) -> IpAddr {
        self.addr
    }

    /// The prefix length in bits.
    #[must_use]
    pub const fn prefix(&self) -> u8 {
        self.prefix
    }

    /// Whether this is a single host (the full prefix).
    #[must_use]
    pub fn is_host(&self) -> bool {
        self.prefix == if self.addr.is_ipv4() { 32 } else { 128 }
    }

    /// The network address: the address with its host bits cleared.
    #[must_use]
    pub fn network(&self) -> IpAddr {
        match self.addr {
            IpAddr::V4(a) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                IpAddr::V4(Ipv4Addr::from(u32::from(a) & mask))
            }
            IpAddr::V6(a) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                IpAddr::V6(Ipv6Addr::from(u128::from(a) & mask))
            }
        }
    }

    /// Whether `addr` lies in this network.
    #[must_use]
    pub fn contains(&self, addr: IpAddr) -> bool {
        addr.is_ipv4() == self.addr.is_ipv4()
            && Self {
                addr,
                prefix: self.prefix,
            }
            .network()
                == self.network()
    }
}

impl fmt::Display for IpNet {
    /// `address/prefix`, always with the prefix.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

impl FromStr for IpNet {
    type Err = Error;

    /// `address[/prefix]`; without a prefix the address is a single host.
    fn from_str(s: &str) -> Result<Self> {
        let (addr, prefix) = parse_inet(s)
            .ok_or_else(|| Error::Conversion(format!("not an IP address or network: {s:?}")))?;
        Ok(Self { addr, prefix })
    }
}

impl From<IpAddr> for IpNet {
    fn from(addr: IpAddr) -> Self {
        Self::host(addr)
    }
}

impl ToSql for IpNet {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.to_string().into_bytes())
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Inet
    }
}

impl FromSql for IpNet {
    fn from_sql(value: &Value) -> Result<Self> {
        text(value, "an IP network")?.parse()
    }
}

/// A network: an address whose bits past the prefix are all zero, as a `CIDR` value
/// (`10.0.0.0/8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Cidr(IpNet);

impl Cidr {
    /// The network `addr/prefix`.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the prefix is too long or `addr` has bits set past it
    /// (`10.0.0.1/8` is a host in a network, an [`IpNet`], not a network).
    pub fn new(addr: IpAddr, prefix: u8) -> Result<Self> {
        let net = IpNet::new(addr, prefix)?;
        if !host_bits_clear(addr, prefix) {
            return Err(Error::Conversion(format!(
                "{net} has bits set to the right of its prefix; the network is {}/{prefix}",
                net.network()
            )));
        }
        Ok(Self(net))
    }

    /// The network address.
    #[must_use]
    pub const fn addr(&self) -> IpAddr {
        self.0.addr
    }

    /// The prefix length in bits.
    #[must_use]
    pub const fn prefix(&self) -> u8 {
        self.0.prefix
    }

    /// Whether `addr` lies in this network.
    #[must_use]
    pub fn contains(&self, addr: IpAddr) -> bool {
        self.0.contains(addr)
    }
}

impl From<Cidr> for IpNet {
    fn from(cidr: Cidr) -> Self {
        cidr.0
    }
}

impl fmt::Display for Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for Cidr {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        let net: IpNet = s.parse()?;
        Self::new(net.addr, net.prefix)
    }
}

impl ToSql for Cidr {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.to_string().into_bytes())
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Cidr
    }
}

impl FromSql for Cidr {
    fn from_sql(value: &Value) -> Result<Self> {
        text(value, "a CIDR network")?.parse()
    }
}

/// A single host address. Reading an `INET` value that has a shorter prefix than the full width
/// (`192.168.1.5/24`) is an error, since the prefix would be lost; read it as an [`IpNet`].
macro_rules! ip_addr_sql {
    ($t:ty, $what:literal, $narrow:expr) => {
        impl ToSql for $t {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                Some(self.to_string().into_bytes())
            }
            fn type_tag(&self) -> TypeTag {
                TypeTag::Inet
            }
        }

        impl FromSql for $t {
            fn from_sql(value: &Value) -> Result<Self> {
                let net = IpNet::from_sql(value)?;
                if !net.is_host() {
                    return Err(Error::Conversion(format!(
                        "{net} is a network, not a single address; read it as an IpNet"
                    )));
                }
                let narrow: fn(IpAddr) -> Option<$t> = $narrow;
                narrow(net.addr).ok_or_else(|| {
                    Error::Conversion(format!("{} is not an {} address", net.addr, $what))
                })
            }
        }
    };
}
ip_addr_sql!(IpAddr, "IP", Some);
ip_addr_sql!(Ipv4Addr, "IPv4", |a| match a {
    IpAddr::V4(a) => Some(a),
    IpAddr::V6(_) => None,
});
ip_addr_sql!(Ipv6Addr, "IPv6", |a| match a {
    IpAddr::V6(a) => Some(a),
    IpAddr::V4(_) => None,
});

/// A hardware address: 6 bytes (`MACADDR`) or 8 bytes (`MACADDR8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MacAddr {
    /// A 6-byte address, bound as `MACADDR`.
    Eui48([u8; 6]),
    /// An 8-byte address, bound as `MACADDR8`.
    Eui64([u8; 8]),
}

impl MacAddr {
    /// The address bytes in transmission order.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Eui48(b) => b,
            Self::Eui64(b) => b,
        }
    }
}

impl fmt::Display for MacAddr {
    /// Lowercase hex pairs separated by colons (`08:00:2b:01:02:03`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&format_mac(self.as_bytes()))
    }
}

impl FromStr for MacAddr {
    type Err = Error;

    /// Six or eight hex pairs, separated by `:` or `-` (or not at all).
    fn from_str(s: &str) -> Result<Self> {
        if let Some(bytes) = parse_mac(s, 6) {
            let mut out = [0_u8; 6];
            out.copy_from_slice(&bytes);
            return Ok(Self::Eui48(out));
        }
        if let Some(bytes) = parse_mac(s, 8) {
            let mut out = [0_u8; 8];
            out.copy_from_slice(&bytes);
            return Ok(Self::Eui64(out));
        }
        Err(Error::Conversion(format!("not a MAC address: {s:?}")))
    }
}

impl ToSql for MacAddr {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.to_string().into_bytes())
    }
    fn type_tag(&self) -> TypeTag {
        match self {
            Self::Eui48(_) => TypeTag::Macaddr,
            Self::Eui64(_) => TypeTag::Macaddr8,
        }
    }
}

impl FromSql for MacAddr {
    fn from_sql(value: &Value) -> Result<Self> {
        text(value, "a MAC address")?.parse()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn networks_parse_validate_and_print() {
        let net: IpNet = "192.168.1.5/24".parse().unwrap();
        assert_eq!(net.prefix(), 24);
        assert_eq!(net.network(), "192.168.1.0".parse::<IpAddr>().unwrap());
        assert!(net.contains("192.168.1.200".parse().unwrap()));
        assert!(!net.contains("192.168.2.1".parse().unwrap()));
        assert_eq!(net.to_string(), "192.168.1.5/24");
        assert!("10.0.0.1/33".parse::<IpNet>().is_err());
        assert!(IpNet::new("::1".parse().unwrap(), 129).is_err());
        assert!(IpNet::host("::1".parse().unwrap()).is_host());
        let zero: IpNet = "0.0.0.0/0".parse().unwrap();
        assert_eq!(zero.network(), "0.0.0.0".parse::<IpAddr>().unwrap());
        assert!(zero.contains("8.8.8.8".parse().unwrap()));

        assert!("10.0.0.0/8".parse::<Cidr>().is_ok());
        assert!("10.0.0.1/8".parse::<Cidr>().is_err());
        assert!("2001:db8::/32".parse::<Cidr>().is_ok());
        assert!("2001:db8::1/32".parse::<Cidr>().is_err());
    }

    #[test]
    fn addresses_read_back_only_without_a_prefix() {
        let host = Value::Typed {
            tag: TypeTag::Inet,
            text: "10.0.0.1".to_owned(),
        };
        assert_eq!(
            IpAddr::from_sql(&host).unwrap(),
            "10.0.0.1".parse::<IpAddr>().unwrap()
        );
        assert!(Ipv6Addr::from_sql(&host).is_err());
        let net = Value::Typed {
            tag: TypeTag::Inet,
            text: "10.0.0.1/8".to_owned(),
        };
        assert!(IpAddr::from_sql(&net).is_err());
        assert_eq!(IpNet::from_sql(&net).unwrap().prefix(), 8);
    }

    #[test]
    fn mac_addresses_of_both_widths() {
        let six: MacAddr = "08:00:2B:01:02:03".parse().unwrap();
        assert_eq!(six.to_string(), "08:00:2b:01:02:03");
        assert_eq!(six.type_tag(), TypeTag::Macaddr);
        let eight: MacAddr = "08-00-2b-01-02-03-04-05".parse().unwrap();
        assert_eq!(eight.type_tag(), TypeTag::Macaddr8);
        assert!("08:00:2b:01:02".parse::<MacAddr>().is_err());
        assert!("zz:00:2b:01:02:03".parse::<MacAddr>().is_err());
    }
}
