//! Per-sample cost estimate for `GET /v2/usage`: manual price table, then
//! the cached price library, then the built-in API rate cards; converted
//! into the display currency (capabilities `usage-price-catalog`,
//! `usage-currency`; docs/usage-pricing.md).

use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;

use chrono::{Datelike, Utc};
use serde::Serialize;
use serde_json::json;
use serde_json::Value;

use crate::config::usage_pricing::Currency;
use crate::config::usage_pricing::EffectiveUsageSettings;
use crate::config::usage_pricing::ExchangeRates;
use crate::config::usage_pricing::PriceSource;
use crate::profiles::provider_category::ProviderCategory;

use super::catalog;
use super::catalog::CatalogCache;
use super::catalog::FxCache;
use super::model::parse_timestamp;
use super::model::UsageAttribution;
use super::model::UsageSample;
use super::price_periods::SCHEDULES;
use super::prices::estimate_cost;
use super::prices::token_cost;
use super::prices::UsagePriceTable;
use super::pricing::api_tier_multiplier;
use super::pricing::derive_sample_estimates;

/// Where a sample's price came from (`priceSources` in reports).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum PriceOrigin {
    #[serde(rename = "manual")]
    Manual,
    #[serde(rename = "litellm")]
    Litellm,
    #[serde(rename = "models.dev")]
    ModelsDev,
    /// cutex's built-in API rate cards (`apiEquivalentUsd`).
    #[serde(rename = "builtin")]
    Builtin,
}

impl PriceOrigin {
    pub fn key(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Litellm => "litellm",
            Self::ModelsDev => "models.dev",
            Self::Builtin => "builtin",
        }
    }

    fn library(source: PriceSource) -> Option<Self> {
        match source {
            PriceSource::Litellm => Some(Self::Litellm),
            PriceSource::ModelsDev => Some(Self::ModelsDev),
            PriceSource::Manual => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct SamplePrice {
    pub amount: f64,
    pub currency: Currency,
    pub origin: PriceOrigin,
}

/// Original currency units per USD and the source of the rate used.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FxQuote {
    pub rate: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_date: Option<String>,
    pub rate_source: &'static str,
}

impl FxQuote {
    pub(crate) fn new(currency: Currency, rates: &ExchangeRates, automatic: Option<&FxCache>) -> Self {
        let rate = rates.per_usd(currency);
        // An auto cache may omit a currency or contain an invalid rate. In
        // either case effective_rates used the configured rate for that currency.
        let applied = automatic.filter(|cache| cache.rates.get(currency.code()) == Some(&rate));
        Self {
            rate,
            rate_date: applied.and_then(|cache| cache.date.clone()),
            rate_source: if applied.is_some() { "auto" } else { "config" },
        }
    }
}

pub struct PriceContext {
    pub manual: Option<UsagePriceTable>,
    manual_index: HashMap<String, String>,
    /// Lowercased `from` → `to` (`modelMap`, capability `usage-model-map`).
    model_map: HashMap<String, String>,
    pub library: Option<Arc<CatalogCache>>,
    pub source: PriceSource,
    pub display: Currency,
    pub rates: ExchangeRates,
    automatic_fx: Option<FxCache>,
    /// Profile name → effective provider category (library key prefixes
    /// when the sample's provider name says nothing).
    pub profile_categories: HashMap<String, ProviderCategory>,
    pub(crate) scheduled_profiles: HashMap<String, &'static str>,
    /// Report metadata (`pricing` object).
    pub info: Value,
}

impl PriceContext {
    /// Context from explicit parts (tests, callers with their own data).
    pub fn new(
        settings: &EffectiveUsageSettings,
        manual: Option<UsagePriceTable>,
        library: Option<Arc<CatalogCache>>,
        rates: ExchangeRates,
    ) -> Self {
        let library = library.filter(|_| settings.price_source != PriceSource::Manual);
        let model_map = manual.as_ref().map(UsagePriceTable::model_map_index).unwrap_or_default();
        let manual = manual.filter(|table| !table.models.is_empty());
        let manual_index = manual.as_ref().map(UsagePriceTable::index).unwrap_or_default();
        Self {
            manual,
            manual_index,
            model_map,
            library,
            source: settings.price_source,
            display: settings.display_currency,
            rates,
            automatic_fx: None,
            profile_categories: HashMap::new(),
            scheduled_profiles: HashMap::new(),
            info: Value::Null,
        }
    }

    /// Context from the daemon's settings and caches. Returns warnings.
    pub fn load_at(
        cache_dir: &Path,
        settings: &EffectiveUsageSettings,
        manual: Option<UsagePriceTable>,
    ) -> (Self, Vec<String>) {
        let mut warnings = Vec::new();
        let library = (settings.price_source != PriceSource::Manual)
            .then(|| catalog::load_catalog_cached(&catalog::catalog_file(cache_dir, settings.price_source)))
            .flatten();
        if settings.price_source != PriceSource::Manual {
            match &library {
                None => warnings.push(format!(
                    "price library {} not downloaded yet; built-in and manual prices only",
                    settings.price_source.key()
                )),
                Some(cache) if cache.models.is_empty() => warnings.push(format!(
                    "price library {} unavailable ({}); built-in and manual prices only",
                    settings.price_source.key(),
                    cache.last_error.as_deref().unwrap_or("no data")
                )),
                Some(_) => {}
            }
        }
        let (rates, rates_source, fx) = catalog::effective_rates(cache_dir, settings);
        let mut context = Self::new(settings, manual, library, rates);
        context.info = pricing_info(settings, context.library.as_deref(), &rates, rates_source, fx.as_ref());
        context.automatic_fx = fx.filter(|_| rates_source == "auto");
        (context, warnings)
    }

    /// Model a sample is priced as through `modelMap`: the sample's pricing
    /// model (configuration id), then its display model, each tried as
    /// `<provider>/<model>` and through the normalized forms
    /// (`catalog::model_candidates`), like manual keys. One hop only.
    pub fn mapped_model(&self, sample: &UsageSample) -> Option<&str> {
        if self.model_map.is_empty() {
            return None;
        }
        let attribution = &sample.attribution;
        let provider = attribution.provider.as_deref().map(|p| p.trim().to_ascii_lowercase());
        let mut models = vec![attribution.pricing_model()?];
        if let Some(model) = attribution.model.as_deref() {
            if !models.contains(&model) {
                models.push(model);
            }
        }
        for model in models {
            let mut names = Vec::new();
            if let Some(provider) = &provider {
                names.push(format!("{provider}/{}", model.trim().to_ascii_lowercase()));
            }
            for candidate in catalog::model_candidates(model) {
                if let Some(provider) = &provider {
                    names.push(format!("{provider}/{candidate}"));
                }
                names.push(candidate);
            }
            if let Some(to) = names.iter().find_map(|name| self.model_map.get(name)) {
                return Some(to.as_str());
            }
        }
        None
    }

    /// Cost of one sample in the display currency and its origin; a mapped
    /// sample (`mapped_model`) is priced as its target model.
    pub fn price(&self, sample: &UsageSample) -> Option<(f64, PriceOrigin)> {
        self.price_mapped(sample).0
    }

    /// `price` plus the model-map or fallback target the sample was priced as.
    pub fn price_mapped(&self, sample: &UsageSample) -> (Option<(f64, PriceOrigin)>, Option<&str>) {
        let (price, model) = self.original_price_mapped(sample);
        (price.map(|price| (self.to_display(price), price.origin)), model)
    }

    pub(super) fn to_display(&self, price: SamplePrice) -> f64 {
        self.rates.convert(price.amount, price.currency, self.display)
    }

    pub(super) fn fx_quote(&self, currency: Currency) -> FxQuote {
        FxQuote::new(currency, &self.rates, self.automatic_fx.as_ref())
    }

    pub(super) fn original_price_mapped(&self, sample: &UsageSample) -> (Option<SamplePrice>, Option<&str>) {
        let (mut price, mapped) = self.base_price_mapped(sample);
        if let Some(price) = &mut price {
            if let Some(schedule) = self.sample_schedule(sample, mapped) {
                if let Ok(at) = parse_timestamp(&sample.observed_at) {
                    price.amount *= schedule.multiplier(at.with_timezone(&Utc));
                }
            }
        }
        (price, mapped)
    }

    fn sample_schedule(&self, sample: &UsageSample, mapped: Option<&str>) -> Option<&'static super::price_periods::Schedule> {
        if sample.source.is_some() {
            return None;
        }
        let profile = sample.profile_id.as_ref().or(sample.profile.as_ref())?;
        let provider = *self.scheduled_profiles.get(profile)?;
        let model = mapped.or(sample.attribution.model.as_deref()).or(sample.attribution.request_model.as_deref())?;
        SCHEDULES.iter().find(|schedule| schedule.provider == provider && schedule.matches_model(model))
    }

    fn base_price_mapped(&self, sample: &UsageSample) -> (Option<SamplePrice>, Option<&str>) {
        if let Some(cost) = self.profile_price(sample) {
            return (Some(cost), None);
        }
        if let Some(to) = self.mapped_model(sample) {
            return (self.price_as_model(sample, to), Some(to));
        }
        let recorded_price = self.price_as(&sample.attribution, sample);
        if recorded_price.is_some() || self.source == PriceSource::Manual {
            return (recorded_price, None);
        }
        let Some(to) = fallback_pricing_model(sample) else {
            return (None, None);
        };
        let cost = self.price_as_model(sample, to);
        (cost, cost.map(|_| to))
    }

    fn profile_price(&self, sample: &UsageSample) -> Option<SamplePrice> {
        let table = self.manual.as_ref()?;
        let id = sample.profile_id.as_deref()?;
        let prefix = format!("profile/{}/", id.to_ascii_lowercase());
        let attribution = &sample.attribution;
        let price = attribution.model.as_deref().into_iter().chain(attribution.request_model.as_deref())
            .map(|model| format!("{prefix}{}", model.trim().to_ascii_lowercase()))
            .find_map(|key| self.manual_index.get(&key).and_then(|stored| table.models.get(stored)))?;
        let currency = table.entry_currency(price)?;
        Some(SamplePrice { amount: estimate_cost(price, &sample.tokens), currency, origin: PriceOrigin::Manual })
    }

    fn price_as_model(&self, sample: &UsageSample, model: &str) -> Option<SamplePrice> {
        let mut attribution = sample.attribution.clone();
        attribution.model = Some(model.to_string());
        attribution.request_model = None;
        self.price_as(&attribution, sample)
    }

    fn price_as(&self, attribution: &UsageAttribution, sample: &UsageSample) -> Option<SamplePrice> {
        let model = attribution.pricing_model()?;
        if let Some(table) = &self.manual {
            // An explicit configuration price wins, but its normalized display
            // name must not accidentally select an unrelated model's price.
            let configured = attribution.request_model.as_ref().and_then(|_| {
                table.exact_price_for_indexed(&self.manual_index, attribution.provider.as_deref(), attribution.model.as_deref())
            });
            if let Some((_, price)) = configured.or_else(||
                table.price_for_indexed(&self.manual_index, attribution.provider.as_deref(), Some(model)))
            {
                if let Some(currency) = table.entry_currency(price) {
                    let cost = estimate_cost(price, &sample.tokens);
                    return Some(SamplePrice { amount: cost, currency, origin: PriceOrigin::Manual });
                }
            }
        }
        if let (Some(library), Some(origin)) = (&self.library, PriceOrigin::library(self.source)) {
            let category = sample.profile.as_ref().and_then(|profile| self.profile_categories.get(profile)).copied();
            if let Some((_, price)) = library.lookup(attribution.provider.as_deref(), category, model) {
                if let Some(multiplier) =
                    api_tier_multiplier(attribution.provider.as_deref(), model, attribution.service_tier.as_deref())
                {
                    let long = price
                        .long_context
                        .as_ref()
                        .filter(|long| sample.tokens.input_tokens > long.above_tokens);
                    let usd = match long {
                        Some(long) => token_cost(&sample.tokens, long.input, long.cached_input, long.cache_write_input, long.output),
                        None => token_cost(&sample.tokens, price.input, price.cached_input, price.cache_write_input, price.output),
                    } * multiplier;
                    return Some(SamplePrice { amount: usd, currency: Currency::Usd, origin });
                }
            }
        }
        if self.source != PriceSource::Manual {
            if let Some(nanos) = derive_sample_estimates(attribution, &sample.tokens).api_equivalent_usd_nanos {
                let usd = nanos as f64 / 1e9;
                return Some(SamplePrice { amount: usd, currency: Currency::Usd, origin: PriceOrigin::Builtin });
            }
        }
        None
    }
}

fn fallback_pricing_model(sample: &UsageSample) -> Option<&'static str> {
    let attribution = &sample.attribution;
    if attribution.request_model.is_some() {
        return None;
    }
    match (attribution.provider.as_deref()?, attribution.model.as_deref()?) {
        // The Spark preview is the small, low-latency sibling of GPT-5.3-Codex.
        // https://openai.com/index/introducing-gpt-5-3-codex-spark/ (2026-12-10)
        ("openai", "gpt-5.3-codex-spark") => Some("gpt-5.3-codex"),
        // Audited Claude Code 2.1.301 assistant transcripts resolve this
        // October cohort to Sonnet 5.5. Keep other dates and sources unmapped.
        ("cute-claude", "sonnet") if sample.source.is_none()
            && observed_in_october_2026(sample, 10..=24) =>
        {
            Some("claude-sonnet-5-5")
        }
        // The October 2026 Enterprise rate card identified the Auto Review
        // model as GPT-5.4. Apply its API-equivalent price to the historical
        // Codex imports only; current ChatGPT auto-review checks are free.
        // https://help.openai.com/en/articles/20001415 (2026-12-10)
        ("openai", "codex-auto-review") if sample.source.as_ref().is_some_and(|source| {
            source.kind == "codex" && source.billing.as_deref() == Some("subscription")
        })
            && observed_in_october_2026(sample, 6..=11) =>
        {
            Some("gpt-5.4")
        }
        _ => None,
    }
}

fn observed_in_october_2026(sample: &UsageSample, days: RangeInclusive<u32>) -> bool {
    parse_timestamp(&sample.observed_at).is_ok_and(|timestamp| {
        let utc = timestamp.with_timezone(&Utc);
        utc.year() == 2026 && utc.month() == 10 && days.contains(&utc.day())
    })
}

/// `pricing` object of the usage report / prices resource.
pub fn pricing_info(
    settings: &EffectiveUsageSettings,
    library: Option<&CatalogCache>,
    rates: &ExchangeRates,
    rates_source: &str,
    fx: Option<&FxCache>,
) -> Value {
    json!({
        "priceSource": settings.price_source.key(),
        "displayCurrency": settings.display_currency.code(),
        "exchangeRates": rates.view(),
        "exchangeRatesSource": rates_source,
        "exchangeRatesAutoFetch": settings.exchange_rate_auto_fetch,
        "exchangeRatesFetchedAt": fx.and_then(|fx| fx.fetched_at.clone()),
        "exchangeRatesDate": fx.and_then(|fx| fx.date.clone()),
        "exchangeRatesError": fx.and_then(|fx| fx.last_error.clone()),
        "catalog": library.map(|cache| json!({
            "source": cache.source,
            "url": cache.url,
            "fetchedAt": cache.fetched_at,
            "checkedAt": cache.checked_at,
            "lastError": cache.last_error,
            "modelCount": cache.models.len(),
        })),
    })
}
