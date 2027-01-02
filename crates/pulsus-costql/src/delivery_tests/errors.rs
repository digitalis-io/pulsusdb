//! Every refusal of the routes of CostQL, and its answer.

use pulsus_clickhouse::ChError;

use pulsus_catalogue::claim::ClaimError;
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::fields::Refusal;

use crate::kind::CostQl;

/// T7.
#[test]
fn each_error_has_one_answer() {
    let server = |code| {
        DeliveryError::from(ClaimError::Server(ChError::Server {
            code,
            message: "refused".to_owned(),
        }))
        .of_kind::<CostQl>()
    };
    let cases = [
        (
            DeliveryError::Tenant(pulsus_model::TenantError),
            (400, "bad_data", "invalid X-Scope-OrgID"),
        ),
        (
            DeliveryError::BodyTooLarge,
            (413, "bad_data", "the body is over 1 MiB"),
        ),
        (
            DeliveryError::Refused(Refusal::new("source_id", "is required")),
            (400, "bad_data", "source_id: is required"),
        ),
        (
            DeliveryError::NoSource("gcp-main".to_owned()),
            (404, "not_found", "no source gcp-main"),
        ),
        (
            DeliveryError::OtherContent("source gcp-main".to_owned()),
            (
                409,
                "conflict",
                "IDEMPOTENCY_CONFLICT: source gcp-main is registered with other content",
            ),
        ),
        (
            DeliveryError::BelowNewest {
                asked: 1,
                newest: 2,
            },
            (
                409,
                "conflict",
                "VERSION_CONFLICT: manifest 1 is below the newest, 2",
            ),
        ),
        (
            DeliveryError::NoImport("40c8-1".to_owned()),
            (404, "not_found", "no import 40c8-1"),
        ),
        (
            DeliveryError::Quarantined {
                import: "40c8-1".to_owned(),
            },
            (
                409,
                "conflict",
                "VERSION_CONFLICT: import 40c8-1 is quarantined",
            ),
        ),
        (
            DeliveryError::Expired {
                import: "40c8-1".to_owned(),
            },
            (
                409,
                "conflict",
                "VERSION_CONFLICT: import 40c8-1 has expired; create it again",
            ),
        ),
        (
            DeliveryError::NotReplayable {
                import: "40c8-1".to_owned(),
                state: "published",
            },
            (
                409,
                "conflict",
                "VERSION_CONFLICT: import 40c8-1 is published; only a failed load can be \
                 replayed",
            ),
        ),
        (
            DeliveryError::OtherPart(1),
            (
                409,
                "conflict",
                "IDEMPOTENCY_CONFLICT: part 1 is held with another SHA-256",
            ),
        ),
        (
            DeliveryError::PartsMissing {
                numbers: vec![2, 3],
                count: 2,
                of: 3,
            },
            (409, "conflict", "2 of 3 parts are missing"),
        ),
        (
            DeliveryError::PartTooLarge(1 << 31),
            (
                413,
                "bad_data",
                "the part is over 2147483648 bytes; send fewer rows per part",
            ),
        ),
        (
            DeliveryError::NotNow("the part did not arrive in time".to_owned()),
            (
                503,
                "unavailable",
                "SOURCE_UNAVAILABLE: the part did not arrive in time; send it again",
            ),
        ),
        (
            server(60),
            (
                503,
                "unavailable",
                "SOURCE_UNAVAILABLE: this database was built without CostQL",
            ),
        ),
        (
            DeliveryError::NotReady,
            (
                503,
                "unavailable",
                "SOURCE_UNAVAILABLE: the storage connection is not ready; send it again",
            ),
        ),
        (
            server(210),
            (
                503,
                "unavailable",
                "SOURCE_UNAVAILABLE: server [210]: refused; send it again",
            ),
        ),
        (
            DeliveryError::from(ClaimError::NotOnEveryServer),
            (
                503,
                "unavailable",
                "SOURCE_UNAVAILABLE: the registration is not yet on every server; send it again",
            ),
        ),
        (
            DeliveryError::from(ClaimError::TwoRows {
                table: "cost_sources".to_owned(),
                key: "t1/gcp-main".to_owned(),
            }),
            (
                503,
                "unavailable",
                "SOURCE_UNAVAILABLE: two registrations stand under one key; send it again",
            ),
        ),
    ];
    for (error, (status, error_type, text)) in cases {
        let answer = error.answer();
        let is_missing = matches!(error, DeliveryError::PartsMissing { .. });
        assert_eq!(error.missing_parts(), is_missing.then_some(&[2, 3][..]));
        assert_eq!(
            (answer.status, answer.error_type, error.text().as_str()),
            (status, error_type, text)
        );
    }
}
