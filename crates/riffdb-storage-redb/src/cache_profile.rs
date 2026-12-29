//! Per-database `redb` and locator cache sizing profiles (`ADR-0446` Decision 1).
//!
//! Cache sizing is strictly an internal memory budget; it never alters commit
//! durability, MVCC snapshot isolation, journal framing, or crash recovery.

/// Fixed `redb` page-cache budget for the primary checkpoint under [`RedbCacheProfile::Standard`].
pub(crate) const STANDARD_PRIMARY_REDB_CACHE_BYTES: usize = 12 * 1024 * 1024;
/// Fixed `redb` page-cache budget for the derived sidecar under [`RedbCacheProfile::Standard`].
pub(crate) const STANDARD_DERIVED_REDB_CACHE_BYTES: usize = 4 * 1024 * 1024;
/// Positive locator cache ceiling under [`RedbCacheProfile::Standard`].
pub(crate) const STANDARD_LOCATOR_CACHE_CEILING_BYTES: usize = 16 * 1024 * 1024;

/// Bounded `redb` page-cache budget for the primary checkpoint under [`RedbCacheProfile::Compact`].
pub(crate) const COMPACT_PRIMARY_REDB_CACHE_BYTES: usize = 2 * 1024 * 1024;
/// Bounded `redb` page-cache budget for the derived sidecar under [`RedbCacheProfile::Compact`].
pub(crate) const COMPACT_DERIVED_REDB_CACHE_BYTES: usize = 512 * 1024;
/// Per-database positive locator cache ceiling under [`RedbCacheProfile::Compact`].
pub(crate) const COMPACT_LOCATOR_CACHE_CEILING_BYTES: usize = 1024 * 1024;

/// Configurable per-database cache sizing profile (`ADR-0446` Decision 1).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RedbCacheProfile {
    /// Existing default cache budgets (`12 MiB` primary, `4 MiB` derived, `16 MiB` locator ceiling).
    #[default]
    Standard,
    /// High-density multi-tenant cache budgets (`2 MiB` primary, `512 KiB` derived, `1 MiB` locator ceiling).
    Compact,
}

impl RedbCacheProfile {
    /// Parses `"standard"` or `"compact"` (case-sensitive).
    #[must_use]
    pub fn from_name(raw: &str) -> Option<Self> {
        match raw {
            "standard" => Some(Self::Standard),
            "compact" => Some(Self::Compact),
            _ => None,
        }
    }

    /// Canonical TOML / configuration identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Compact => "compact",
        }
    }

    /// Primary `redb` page-cache size in bytes.
    #[must_use]
    pub const fn primary_redb_cache_bytes(self) -> usize {
        match self {
            Self::Standard => STANDARD_PRIMARY_REDB_CACHE_BYTES,
            Self::Compact => COMPACT_PRIMARY_REDB_CACHE_BYTES,
        }
    }

    /// Derived sidecar `redb` page-cache size in bytes.
    #[must_use]
    pub const fn derived_redb_cache_bytes(self) -> usize {
        match self {
            Self::Standard => STANDARD_DERIVED_REDB_CACHE_BYTES,
            Self::Compact => COMPACT_DERIVED_REDB_CACHE_BYTES,
        }
    }

    /// Per-database positive command-locator cache ceiling in bytes.
    #[must_use]
    pub const fn locator_cache_ceiling_bytes(self) -> usize {
        match self {
            Self::Standard => STANDARD_LOCATOR_CACHE_CEILING_BYTES,
            Self::Compact => COMPACT_LOCATOR_CACHE_CEILING_BYTES,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_profile_budgets_match_adr_0446() {
        assert_eq!(RedbCacheProfile::default(), RedbCacheProfile::Standard);
        assert_eq!(
            RedbCacheProfile::Standard.primary_redb_cache_bytes(),
            12 * 1024 * 1024
        );
        assert_eq!(
            RedbCacheProfile::Standard.derived_redb_cache_bytes(),
            4 * 1024 * 1024
        );
        assert_eq!(
            RedbCacheProfile::Standard.locator_cache_ceiling_bytes(),
            16 * 1024 * 1024
        );
        assert_eq!(
            RedbCacheProfile::Compact.primary_redb_cache_bytes(),
            2 * 1024 * 1024
        );
        assert_eq!(
            RedbCacheProfile::Compact.derived_redb_cache_bytes(),
            512 * 1024
        );
        assert_eq!(
            RedbCacheProfile::Compact.locator_cache_ceiling_bytes(),
            1024 * 1024
        );
        assert_eq!(
            RedbCacheProfile::from_name("standard"),
            Some(RedbCacheProfile::Standard)
        );
        assert_eq!(
            RedbCacheProfile::from_name("compact"),
            Some(RedbCacheProfile::Compact)
        );
        assert_eq!(RedbCacheProfile::from_name("unlimited"), None);
    }
}
