//! Model to queue routing and the gateway headers sent with each request.

use std::collections::{BTreeMap, HashMap};

use crate::{
    codes::excerpt,
    config::{RouteConfig, RoutingConfig},
};

/// Header carrying the inference objective of a request, read by the
/// endpoint picker.
pub const OBJECTIVE_HEADER: &str = "x-llm-d-inference-objective";

/// Header carrying the fairness ID of a request, read by the endpoint
/// picker's flow control.
pub const FAIRNESS_HEADER: &str = "x-llm-d-inference-fairness-id";

/// Where one line goes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Route {
    /// Position of the queue in [`Router::queues`].
    pub(crate) queue: usize,
    /// Inference objective, if configured.
    pub(crate) objective: Option<String>,
    /// Provider of requests with a signed GCS URL, if configured.
    pub(crate) provider: Option<String>,
}

/// Routes lines by model.
#[derive(Clone, Debug)]
pub(crate) struct Router {
    /// Distinct queue names, in first-seen order: default route, then models
    /// by name.
    queues: Vec<String>,
    /// Route of each model.
    models: HashMap<String, Route>,
    /// Route of other models and of lines without one.
    default: Option<Route>,
    /// Send the tenant as fairness ID.
    fairness_from_tenant: bool,
}

impl Router {
    /// A router over validated routing settings, sending the tenant as
    /// fairness ID when `fairness_from_tenant` is true.
    pub(crate) fn new(config: &RoutingConfig, fairness_from_tenant: bool) -> Self {
        let mut queues: Vec<String> = Vec::new();
        let mut route = |config: &RouteConfig| {
            let queue = queues
                .iter()
                .position(|queue| *queue == config.queue)
                .unwrap_or_else(|| {
                    queues.push(config.queue.clone());
                    queues.len().saturating_sub(1)
                });
            Route {
                queue,
                objective: config.inference_objective.clone(),
                provider: config.provider.clone(),
            }
        };
        let default = config.default_route.as_ref().map(&mut route);
        let models = config
            .models
            .iter()
            .map(|(model, config)| (model.clone(), route(config)))
            .collect();
        Self {
            queues,
            models,
            default,
            fairness_from_tenant,
        }
    }

    /// Queue names; a route's `queue` indexes this list.
    pub(crate) fn queues(&self) -> &[String] {
        &self.queues
    }

    /// The route of a line with body model `model`, if any.
    pub(crate) fn route(&self, model: Option<&str>) -> Option<&Route> {
        model
            .and_then(|model| self.models.get(model))
            .or(self.default.as_ref())
    }

    /// Apply the per-tenant gateway header to `headers`, if configured.
    pub(crate) fn apply_tenant_header(&self, tenant: &str, headers: &mut BTreeMap<String, String>) {
        if self.fairness_from_tenant {
            headers.insert(FAIRNESS_HEADER.to_owned(), tenant.to_owned());
        }
    }

    /// Apply the per-route gateway header to `headers`, if configured.
    pub(crate) fn apply_route_header(&self, route: &Route, headers: &mut BTreeMap<String, String>) {
        if let Some(objective) = &route.objective {
            headers.insert(OBJECTIVE_HEADER.to_owned(), objective.clone());
        }
    }
}

/// The error message of a line whose model has no route.
pub(crate) fn no_route_message(model: Option<&str>) -> String {
    match model {
        Some(model) => format!(
            "model `{}` is not configured for batch dispatch",
            excerpt(model)
        ),
        None => "the request body names no model and no default route is configured".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::{
        config::{RouteConfig, RoutingConfig},
        routing::{FAIRNESS_HEADER, OBJECTIVE_HEADER, Route, Router, no_route_message},
    };

    fn route(queue: &str, objective: Option<&str>) -> RouteConfig {
        RouteConfig {
            queue: queue.to_owned(),
            inference_objective: objective.map(str::to_owned),
            provider: None,
        }
    }

    #[test]
    fn models_route_to_their_queue_and_others_to_the_default() {
        let router = Router::new(
            &RoutingConfig {
                models: BTreeMap::from([
                    ("a".to_owned(), route("qa", Some("critical"))),
                    ("b".to_owned(), route("qb", None)),
                    ("c".to_owned(), route("qa", None)),
                ]),
                default_route: Some(route("qd", Some("sheddable"))),
                fairness_id_from_tenant: None,
            },
            true,
        );
        assert_eq!(router.queues(), ["qd", "qa", "qb"]);
        assert_eq!(
            router.route(Some("a")),
            Some(&Route {
                queue: 1,
                objective: Some("critical".to_owned()),
                provider: None,
            })
        );
        assert_eq!(router.route(Some("b")).unwrap().queue, 2);
        assert_eq!(router.route(Some("c")).unwrap().queue, 1);
        assert_eq!(router.route(Some("c")).unwrap().objective, None);
        let fallback = Route {
            queue: 0,
            objective: Some("sheddable".to_owned()),
            provider: None,
        };
        assert_eq!(router.route(Some("z")), Some(&fallback));
        assert_eq!(router.route(None), Some(&fallback));
    }

    #[test]
    fn without_a_default_unknown_models_have_no_route() {
        let router = Router::new(
            &RoutingConfig {
                models: BTreeMap::from([("a".to_owned(), route("qa", None))]),
                default_route: None,
                fairness_id_from_tenant: None,
            },
            false,
        );
        assert!(router.route(Some("A")).is_none());
        assert!(router.route(None).is_none());
        assert_eq!(
            no_route_message(Some("A")),
            "model `A` is not configured for batch dispatch"
        );
        assert!(no_route_message(None).contains("no model"));
        let long = no_route_message(Some(&"m".repeat(1 << 20)));
        assert!(long.len() < 400, "{}", long.len());
        assert!(long.contains("m..."), "{long}");
    }

    #[test]
    fn gateway_headers_override_pass_through_headers() {
        let config = RoutingConfig {
            models: BTreeMap::new(),
            default_route: Some(route("q", Some("critical"))),
            fairness_id_from_tenant: None,
        };
        let router = Router::new(&config, true);
        let target = router.route(None).unwrap().clone();
        let mut headers = BTreeMap::from([
            (OBJECTIVE_HEADER.to_owned(), "spoofed".to_owned()),
            (FAIRNESS_HEADER.to_owned(), "spoofed".to_owned()),
            ("authorization".to_owned(), "Bearer x".to_owned()),
        ]);
        router.apply_tenant_header("tenant-a", &mut headers);
        router.apply_route_header(&target, &mut headers);
        assert_eq!(headers[OBJECTIVE_HEADER], "critical");
        assert_eq!(headers[FAIRNESS_HEADER], "tenant-a");
        assert_eq!(headers["authorization"], "Bearer x");

        let router = Router::new(&config, false);
        let mut headers = BTreeMap::new();
        router.apply_tenant_header("tenant-a", &mut headers);
        router.apply_route_header(&target, &mut headers);
        assert_eq!(headers.len(), 1);
        assert!(!headers.contains_key(FAIRNESS_HEADER));
    }
}
