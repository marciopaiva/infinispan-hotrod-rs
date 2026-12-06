//! `Infinispan\Admin`: creating and removing caches and templates on the
//! server, so applications and framework commands can set up their own
//! caches instead of editing the server's configuration by hand.

use ext_php_rs::prelude::*;
use hotrod_protocol::{AdminFlag, CacheConfig};

use crate::errors::invalid;
use crate::process;
use crate::settings::Settings;

/// Server administration, from `Client::admin()`.
#[php_class]
#[php(name = "Infinispan\\Admin")]
pub struct Admin {
    pub(crate) settings: Settings,
}

/// A cache's configuration from a template name or a full definition,
/// exactly one of the two. Plain Rust, so it is unit tested without a PHP
/// engine; `config` turns the error into a `ValueError`.
fn choose(template: Option<String>, configuration: Option<String>) -> Option<CacheConfig> {
    match (template, configuration) {
        (Some(template), None) => Some(CacheConfig::Template(template)),
        (None, Some(definition)) => Some(CacheConfig::Definition(definition)),
        _ => None,
    }
}

fn config(template: Option<String>, configuration: Option<String>) -> PhpResult<CacheConfig> {
    choose(template, configuration)
        .ok_or_else(|| invalid("pass exactly one of `template` and `configuration`"))
}

fn flags(volatile: bool) -> Vec<AdminFlag> {
    if volatile {
        vec![AdminFlag::Volatile]
    } else {
        Vec::new()
    }
}

impl Admin {
    fn run<T>(
        &self,
        op: impl AsyncFnOnce(hotrod_protocol::HotRodClient) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        process::run(&self.settings, op)
    }
}

#[php_impl]
impl Admin {
    /// The names of the caches on the server.
    pub fn cache_names(&self) -> PhpResult<Vec<String>> {
        self.run(async |client| client.administration().cache_names().await)
    }

    /// Creates a cache from a template name, such as
    /// `org.infinispan.DIST_SYNC`, or from a configuration in XML, JSON
    /// or YAML. Fails if the cache exists. A volatile cache is not
    /// persisted in the server's configuration, so it is gone after a
    /// restart.
    #[php(defaults(volatile = false))]
    pub fn create_cache(
        &self,
        name: String,
        template: Option<String>,
        configuration: Option<String>,
        volatile: bool,
    ) -> PhpResult<()> {
        let config = config(template, configuration)?;
        self.run(async move |client| {
            client
                .administration()
                .with_flags(flags(volatile))
                .create_cache(&name, config)
                .await
        })
    }

    /// Like `createCache`, but does nothing if the cache exists.
    #[php(defaults(volatile = false))]
    pub fn get_or_create_cache(
        &self,
        name: String,
        template: Option<String>,
        configuration: Option<String>,
        volatile: bool,
    ) -> PhpResult<()> {
        let config = config(template, configuration)?;
        self.run(async move |client| {
            client
                .administration()
                .with_flags(flags(volatile))
                .get_or_create_cache(&name, config)
                .await
        })
    }

    /// Removes a cache and its data from the whole cluster.
    pub fn remove_cache(&self, name: String) -> PhpResult<()> {
        self.run(async move |client| client.administration().remove_cache(&name).await)
    }

    /// Rebuilds the index of an indexed cache from its data.
    pub fn reindex(&self, name: String) -> PhpResult<()> {
        self.run(async move |client| client.administration().reindex_cache(&name).await)
    }

    /// Updates an indexed cache's index schema after its Protobuf schema
    /// changed.
    pub fn update_index_schema(&self, name: String) -> PhpResult<()> {
        self.run(async move |client| client.administration().update_index_schema(&name).await)
    }

    /// Creates a cache template that later caches can name, from a
    /// configuration in XML, JSON or YAML.
    #[php(defaults(volatile = false))]
    pub fn create_template(
        &self,
        name: String,
        configuration: String,
        volatile: bool,
    ) -> PhpResult<()> {
        self.run(async move |client| {
            client
                .administration()
                .with_flags(flags(volatile))
                .create_template(&name, Some(&configuration))
                .await
        })
    }

    pub fn remove_template(&self, name: String) -> PhpResult<()> {
        self.run(async move |client| client.administration().remove_template(&name).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cache_needs_exactly_one_kind_of_configuration() {
        assert!(matches!(
            choose(Some("t".into()), None),
            Some(CacheConfig::Template(name)) if name == "t"
        ));
        assert!(matches!(
            choose(None, Some("<local-cache/>".into())),
            Some(CacheConfig::Definition(_))
        ));
        assert!(choose(None, None).is_none());
        assert!(choose(Some("t".into()), Some("<local-cache/>".into())).is_none());
    }
}
