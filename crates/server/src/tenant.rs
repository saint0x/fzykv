use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TenantTier {
    Basic,
    Pro,
    Enterprise,
}

impl TenantTier {
    pub fn parse(input: &str) -> Option<Self> {
        match input.to_ascii_lowercase().as_str() {
            "basic" => Some(Self::Basic),
            "pro" => Some(Self::Pro),
            "enterprise" => Some(Self::Enterprise),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantQuota {
    pub max_keys: u64,
    pub max_versions: u64,
    pub max_rps: u64,
    pub max_inflight: u64,
    pub max_p99_us: u64,
    pub max_error_rate_ppm: u64,
}

impl Default for TenantQuota {
    fn default() -> Self {
        Self {
            max_keys: 100_000_000,
            max_versions: 1_000_000_000,
            max_rps: 2_000,
            max_inflight: 512,
            max_p99_us: 100_000,
            max_error_rate_ppm: 10_000,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantEncryptionKey {
    pub at_rest_key_env: Option<String>,
    pub at_rest_key_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantConfig {
    pub tenant_id: String,
    #[serde(default)]
    pub ledgers: Vec<u32>,
    pub tier: TenantTier,
    #[serde(default)]
    pub quota: TenantQuota,
    #[serde(default)]
    pub encryption: TenantEncryptionKey,
    #[serde(default)]
    pub legal_hold: bool,
}

impl TenantConfig {
    pub fn normalize(&mut self) {
        self.ledgers.sort_unstable();
        self.ledgers.dedup();
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantCatalog {
    #[serde(default)]
    pub tenants: HashMap<String, TenantConfig>,
}

impl TenantCatalog {
    pub fn load(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Self::default());
        }
        let bytes = fs::read(path)?;
        serde_json::from_slice(&bytes).map_err(|err| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("tenant catalog decode failed: {err}"),
            )
        })
    }

    pub fn save(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let bytes = serde_json::to_vec_pretty(self).map_err(|err| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("tenant catalog encode failed: {err}"),
            )
        })?;
        fs::write(path, bytes)?;
        Ok(())
    }

    pub fn upsert(&mut self, mut config: TenantConfig) {
        config.normalize();
        self.tenants.insert(config.tenant_id.clone(), config);
    }

    pub fn remove(&mut self, tenant_id: &str) -> Option<TenantConfig> {
        self.tenants.remove(tenant_id)
    }

    pub fn get(&self, tenant_id: &str) -> Option<&TenantConfig> {
        self.tenants.get(tenant_id)
    }

    pub fn find_by_ledger(&self, ledger_id: u32) -> Option<&TenantConfig> {
        self.tenants
            .values()
            .find(|tenant| tenant.ledgers.binary_search(&ledger_id).is_ok())
    }

    pub fn migrate_ledgers(&mut self, from_tenant: &str, to_tenant: &str, ledgers: &[u32]) {
        if ledgers.is_empty() {
            return;
        }
        if let Some(from) = self.tenants.get_mut(from_tenant) {
            from.ledgers.retain(|ledger| !ledgers.contains(ledger));
        }
        if let Some(to) = self.tenants.get_mut(to_tenant) {
            to.ledgers.extend_from_slice(ledgers);
            to.normalize();
        }
    }
}

pub fn default_tenant_catalog_path(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("tenants.catalog.json")
}
