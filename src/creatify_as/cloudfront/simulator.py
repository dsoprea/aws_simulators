"""In-memory CloudFront control plane for tests without live AWS calls."""

import dataclasses
import datetime
import secrets
import threading
import time
import typing

from botocore.exceptions import ClientError

import creatify_as.cloudfront.signing_utility

CLOUDFRONT_INVALIDATION_ID_PREFIX = "I"
CLOUDFRONT_DISTRIBUTION_ID_PREFIX = "E"


@dataclasses.dataclass
class CloudFrontSimulatorConfig:
  """Identity and timing defaults for one CloudFront simulator instance."""

  account_id: str = "123456789012"
  invalidation_delay_seconds: float = 0.0


@dataclasses.dataclass
class _OriginRecord:
  """One distribution origin row."""

  origin_id: str
  domain_name: str
  origin_path: str


@dataclasses.dataclass
class _DistributionRecord:
  """One CloudFront distribution with optional trusted signing key material."""

  distribution_id: str
  arn: str
  domain_name: str
  alias_hostnames: list[str]
  origins: list[_OriginRecord]
  etag: str
  trusted_key_pair_id: str | None
  private_key_pem: str | None


@dataclasses.dataclass
class _InvalidationRecord:
  """One cache invalidation request for a distribution."""

  invalidation_id: str
  distribution_id: str
  status: str
  create_time: datetime.datetime
  path_items: list[str]
  caller_reference: str


def _build_distribution_arn(account_id: str, distribution_id: str) -> str:
  """Return the AWS ARN string for a distribution ID."""

  return "arn:aws:cloudfront::{account_id}:distribution/{distribution_id}".format(
    account_id=account_id,
    distribution_id=distribution_id,
  )


def _build_cloudfront_domain_name(distribution_id: str) -> str:
  """Return the default cloudfront.net hostname for a distribution ID."""

  return "{distribution_id_lower}.cloudfront.net".format(
    distribution_id_lower=distribution_id.lower(),
  )


def _build_invalidation_location(distribution_id: str, invalidation_id: str) -> str:
  """Return the HTTPS location URL boto returns after create_invalidation."""

  return (
    "https://cloudfront.amazonaws.com/2020-05-31/distribution/"
    "{distribution_id}/invalidation/{invalidation_id}"
  ).format(
    distribution_id=distribution_id,
    invalidation_id=invalidation_id,
  )


class CloudFrontSimulator:
  """Stores distributions and invalidations for boto-shaped fake clients."""

  def __init__(
    self,
    *,
    config: CloudFrontSimulatorConfig | None = None,
    sleep_fn: typing.Callable[[float], None] | None = None,
    time_fn: typing.Callable[[], float] | None = None,
  ) -> None:
    self._config = config if config is not None else CloudFrontSimulatorConfig()
    self._sleep_fn = sleep_fn if sleep_fn is not None else time.sleep
    self._time_fn = time_fn if time_fn is not None else time.time
    self._lock = threading.Lock()
    self._distributions_by_id: dict[str, _DistributionRecord] = {}
    self._invalidations_by_distribution_id: dict[str, dict[str, _InvalidationRecord]] = {}

  def reset(self) -> None:
    """Clear all distributions and invalidations."""

    with self._lock:
      self._distributions_by_id.clear()
      self._invalidations_by_distribution_id.clear()

  def seed_distribution(
    self,
    *,
    distribution_id: str | None = None,
    alias_hostnames: list[str] | None = None,
    origin_domain_name: str,
    origin_id: str = "S3-origin",
    origin_path: str = "",
    trusted_key_pair_id: str | None = None,
    private_key_pem: str | None = None,
  ) -> str:
    """Insert a distribution without an API call; return the distribution ID."""

    if distribution_id is None:
      distribution_id = "{prefix}{token}".format(
        prefix=CLOUDFRONT_DISTRIBUTION_ID_PREFIX,
        token=secrets.token_hex(4).upper(),
      )

    origin_record = _OriginRecord(
      origin_id=origin_id,
      domain_name=origin_domain_name,
      origin_path=origin_path,
    )

    distribution_record = _DistributionRecord(
      distribution_id=distribution_id,
      arn=_build_distribution_arn(self._config.account_id, distribution_id),
      domain_name=_build_cloudfront_domain_name(distribution_id),
      alias_hostnames=list(alias_hostnames) if alias_hostnames is not None else [],
      origins=[origin_record],
      etag="ETAG-{distribution_id}".format(distribution_id=distribution_id),
      trusted_key_pair_id=trusted_key_pair_id,
      private_key_pem=private_key_pem,
    )

    with self._lock:
      self._distributions_by_id[distribution_id] = distribution_record
      self._invalidations_by_distribution_id.setdefault(distribution_id, {})

    return distribution_id

  def seed_trusted_signer_on_distribution(
    self,
    *,
    distribution_id: str,
    key_pair_id: str,
    private_key_pem: str,
  ) -> None:
    """Attach trusted signing key material to an existing distribution."""

    with self._lock:
      distribution_record = self._require_distribution_record_unlocked(distribution_id)

      distribution_record.trusted_key_pair_id = key_pair_id
      distribution_record.private_key_pem = private_key_pem

  def generate_signed_url_for_distribution(
    self,
    *,
    distribution_id: str,
    object_url_path: str,
    expires_in_seconds: int,
    use_custom_policy: bool = False,
  ) -> str:
    """Return a signed HTTPS URL for one object path on the distribution hostname."""

    if expires_in_seconds < 1:
      raise ValueError("expires_in_seconds must be at least 1")

    with self._lock:
      distribution_record = self._require_distribution_record_unlocked(distribution_id)

      if distribution_record.trusted_key_pair_id is None:
        raise ValueError(
          "distribution {distribution_id} has no trusted_key_pair_id; seed signing keys first".format(
            distribution_id=distribution_id,
          ),
        )

      if distribution_record.private_key_pem is None:
        raise ValueError(
          "distribution {distribution_id} has no private_key_pem; seed signing keys first".format(
            distribution_id=distribution_id,
          ),
        )

      key_pair_id = distribution_record.trusted_key_pair_id
      private_key_pem = distribution_record.private_key_pem
      domain_name = distribution_record.domain_name

    expires_at_epoch = int(self._time_fn()) + expires_in_seconds

    if use_custom_policy:
      return creatify_as.cloudfront.signing_utility.build_custom_policy_signed_url(
        distribution_domain_name=domain_name,
        object_url_path=object_url_path,
        key_pair_id=key_pair_id,
        private_key_pem=private_key_pem,
        expires_at_epoch=expires_at_epoch,
      )

    return creatify_as.cloudfront.signing_utility.build_canned_signed_url(
      distribution_domain_name=domain_name,
      object_url_path=object_url_path,
      key_pair_id=key_pair_id,
      private_key_pem=private_key_pem,
      expires_at_epoch=expires_at_epoch,
    )

  def create_invalidation(
    self,
    *,
    distribution_id: str,
    invalidation_batch: dict[str, typing.Any],
  ) -> dict[str, typing.Any]:
    """Create an invalidation batch for one distribution."""

    paths_object = invalidation_batch.get("Paths")

    if paths_object is None:
      self._raise_client_error(
        operation_name="CreateInvalidation",
        error_code="InvalidArgument",
        message="InvalidationBatch.Paths is required",
      )

    path_items = paths_object.get("Items")

    if path_items is None or not isinstance(path_items, list) or len(path_items) < 1:
      self._raise_client_error(
        operation_name="CreateInvalidation",
        error_code="InvalidArgument",
        message="InvalidationBatch.Paths.Items must contain at least one path",
      )

    caller_reference = invalidation_batch.get("CallerReference")

    if caller_reference is None or caller_reference == "":
      caller_reference = "creatify-as-{token}".format(token=secrets.token_hex(8))

    invalidation_id = "{prefix}{token}".format(
      prefix=CLOUDFRONT_INVALIDATION_ID_PREFIX,
      token=secrets.token_hex(8).upper(),
    )

    create_time = datetime.datetime.fromtimestamp(self._time_fn(), tz=datetime.timezone.utc)

    invalidation_record = _InvalidationRecord(
      invalidation_id=invalidation_id,
      distribution_id=distribution_id,
      status="InProgress",
      create_time=create_time,
      path_items=list(path_items),
      caller_reference=caller_reference,
    )

    with self._lock:
      self._require_distribution_record_unlocked(distribution_id)
      invalidation_map = self._invalidations_by_distribution_id.setdefault(distribution_id, {})
      invalidation_map[invalidation_id] = invalidation_record

    delay_seconds = self._config.invalidation_delay_seconds

    if delay_seconds > 0:
      completion_thread = threading.Thread(
        target=self._complete_invalidation_after_delay,
        args=(distribution_id, invalidation_id, delay_seconds),
        daemon=True,
      )
      completion_thread.start()
    else:
      self._mark_invalidation_completed(distribution_id, invalidation_id)

    invalidation_object = self._build_invalidation_object(invalidation_record)

    return {
      "Location": _build_invalidation_location(distribution_id, invalidation_id),
      "Invalidation": invalidation_object,
    }

  def get_invalidation(
    self,
    *,
    distribution_id: str,
    invalidation_id: str,
  ) -> dict[str, typing.Any]:
    """Return one invalidation for a distribution."""

    with self._lock:
      self._require_distribution_record_unlocked(distribution_id)
      invalidation_record = self._get_invalidation_record_unlocked(distribution_id, invalidation_id)

    return {"Invalidation": self._build_invalidation_object(invalidation_record)}

  def list_invalidations(
    self,
    *,
    distribution_id: str,
    marker: str | None = None,
    max_items: int | None = None,
  ) -> dict[str, typing.Any]:
    """List invalidations for one distribution (single-page stub)."""

    if marker is not None and marker != "":
      return {
        "InvalidationList": {
          "IsTruncated": False,
          "Items": [],
        },
      }

    with self._lock:
      self._require_distribution_record_unlocked(distribution_id)
      invalidation_map = self._invalidations_by_distribution_id.get(distribution_id, {})
      invalidation_records = list(invalidation_map.values())

    invalidation_records.sort(key=lambda record: record.create_time, reverse=True)

    if max_items is not None:
      invalidation_records = invalidation_records[:max_items]

    invalidation_items = [
      self._build_invalidation_summary_object(invalidation_record)
      for invalidation_record in invalidation_records
    ]

    return {
      "InvalidationList": {
        "IsTruncated": False,
        "Marker": invalidation_items[0]["Id"] if len(invalidation_items) > 0 else "",
        "NextMarker": "",
        "MaxItems": max_items if max_items is not None else 100,
        "Quantity": len(invalidation_items),
        "Items": invalidation_items,
      },
    }

  def get_distribution(self, *, distribution_id: str) -> dict[str, typing.Any]:
    """Return distribution metadata and config."""

    with self._lock:
      distribution_record = self._require_distribution_record_unlocked(distribution_id)

    return {
      "Distribution": self._build_distribution_object(distribution_record),
      "ETag": distribution_record.etag,
    }

  def get_distribution_config(self, *, distribution_id: str) -> dict[str, typing.Any]:
    """Return the distribution configuration document."""

    with self._lock:
      distribution_record = self._require_distribution_record_unlocked(distribution_id)

    return {
      "DistributionConfig": self._build_distribution_config_object(distribution_record),
      "ETag": distribution_record.etag,
    }

  def list_distributions(
    self,
    *,
    marker: str | None = None,
    max_items: int | None = None,
    alias_hostname_filter: str | None = None,
  ) -> dict[str, typing.Any]:
    """List seeded distributions; optional alias filter for simulator lookups."""

    if marker is not None and marker != "":
      return {
        "DistributionList": {
          "IsTruncated": False,
          "Items": [],
        },
      }

    with self._lock:
      distribution_records = list(self._distributions_by_id.values())

    if alias_hostname_filter is not None:
      distribution_records = [
        distribution_record
        for distribution_record in distribution_records
        if alias_hostname_filter in distribution_record.alias_hostnames
      ]

    distribution_records.sort(key=lambda record: record.distribution_id)

    if max_items is not None:
      distribution_records = distribution_records[:max_items]

    distribution_items = [
      self._build_distribution_summary_object(distribution_record)
      for distribution_record in distribution_records
    ]

    return {
      "DistributionList": {
        "IsTruncated": False,
        "Marker": distribution_items[0]["Id"] if len(distribution_items) > 0 else "",
        "MaxItems": max_items if max_items is not None else 100,
        "Quantity": len(distribution_items),
        "Items": distribution_items,
      },
    }

  def wait_for_invalidation_completed(
    self,
    *,
    distribution_id: str,
    invalidation_id: str,
    timeout_seconds: float = 5.0,
    poll_interval_seconds: float = 0.01,
  ) -> None:
    """Poll until an invalidation reaches Completed or raise TimeoutError."""

    deadline = self._time_fn() + timeout_seconds

    while self._time_fn() < deadline:
      with self._lock:
        invalidation_record = self._get_invalidation_record_unlocked(distribution_id, invalidation_id)

        if invalidation_record.status == "Completed":
          return

      self._sleep_fn(poll_interval_seconds)

    raise TimeoutError(
      "invalidation {invalidation_id} on distribution {distribution_id} did not complete".format(
        invalidation_id=invalidation_id,
        distribution_id=distribution_id,
      ),
    )

  def _complete_invalidation_after_delay(
    self,
    distribution_id: str,
    invalidation_id: str,
    delay_seconds: float,
  ) -> None:
    """Mark one invalidation Completed after a delay."""

    self._sleep_fn(delay_seconds)
    self._mark_invalidation_completed(distribution_id, invalidation_id)

  def _mark_invalidation_completed(self, distribution_id: str, invalidation_id: str) -> None:
    """Set invalidation status to Completed."""

    with self._lock:
      invalidation_record = self._get_invalidation_record_unlocked(distribution_id, invalidation_id)
      invalidation_record.status = "Completed"

  def _require_distribution_record_unlocked(self, distribution_id: str) -> _DistributionRecord:
    """Return a distribution or raise NoSuchDistribution (caller holds lock)."""

    distribution_record = self._distributions_by_id.get(distribution_id)

    if distribution_record is None:
      self._raise_client_error(
        operation_name="GetDistribution",
        error_code="NoSuchDistribution",
        message="The specified distribution does not exist.",
      )

    return distribution_record

  def _get_invalidation_record_unlocked(
    self,
    distribution_id: str,
    invalidation_id: str,
  ) -> _InvalidationRecord:
    """Return one invalidation or raise NoSuchInvalidation (caller holds lock)."""

    invalidation_map = self._invalidations_by_distribution_id.get(distribution_id)

    if invalidation_map is None:
      self._raise_client_error(
        operation_name="GetInvalidation",
        error_code="NoSuchInvalidation",
        message="The specified invalidation does not exist.",
      )

    invalidation_record = invalidation_map.get(invalidation_id)

    if invalidation_record is None:
      self._raise_client_error(
        operation_name="GetInvalidation",
        error_code="NoSuchInvalidation",
        message="The specified invalidation does not exist.",
      )

    return invalidation_record

  def _raise_client_error(self, *, operation_name: str, error_code: str, message: str) -> None:
    """Raise a boto-shaped ClientError."""

    raise ClientError(
      {
        "Error": {
          "Code": error_code,
          "Message": message,
        },
      },
      operation_name,
    )

  def _build_distribution_config_object(
    self,
    distribution_record: _DistributionRecord,
  ) -> dict[str, typing.Any]:
    """Return DistributionConfig for get_distribution_config."""

    origin_items = []

    for origin_record in distribution_record.origins:
      origin_object = {
        "Id": origin_record.origin_id,
        "DomainName": origin_record.domain_name,
        "OriginPath": origin_record.origin_path,
        "S3OriginConfig": {
          "OriginAccessIdentity": "",
        },
      }
      origin_items.append(origin_object)

    aliases_object = {
      "Quantity": len(distribution_record.alias_hostnames),
      "Items": list(distribution_record.alias_hostnames),
    }

    return {
      "CallerReference": "creatify-as-{distribution_id}".format(
        distribution_id=distribution_record.distribution_id,
      ),
      "Aliases": aliases_object,
      "DefaultCacheBehavior": {
        "TargetOriginId": origin_items[0]["Id"] if len(origin_items) > 0 else "S3-origin",
        "ViewerProtocolPolicy": "redirect-to-https",
      },
      "Origins": {
        "Quantity": len(origin_items),
        "Items": origin_items,
      },
      "Comment": "",
      "Enabled": True,
    }

  def _build_distribution_object(self, distribution_record: _DistributionRecord) -> dict[str, typing.Any]:
    """Return the Distribution object nested under get_distribution."""

    distribution_config = self._build_distribution_config_object(distribution_record)

    return {
      "Id": distribution_record.distribution_id,
      "ARN": distribution_record.arn,
      "Status": "Deployed",
      "DomainName": distribution_record.domain_name,
      "DistributionConfig": distribution_config,
    }

  def _build_distribution_summary_object(
    self,
    distribution_record: _DistributionRecord,
  ) -> dict[str, typing.Any]:
    """Return one list_distributions summary row."""

    aliases_object = {
      "Quantity": len(distribution_record.alias_hostnames),
      "Items": list(distribution_record.alias_hostnames),
    }

    return {
      "Id": distribution_record.distribution_id,
      "ARN": distribution_record.arn,
      "Status": "Deployed",
      "DomainName": distribution_record.domain_name,
      "Aliases": aliases_object,
    }

  def _build_invalidation_object(self, invalidation_record: _InvalidationRecord) -> dict[str, typing.Any]:
    """Return the Invalidation object for create/get responses."""

    return {
      "Id": invalidation_record.invalidation_id,
      "Status": invalidation_record.status,
      "CreateTime": invalidation_record.create_time,
      "InvalidationBatch": {
        "Paths": {
          "Quantity": len(invalidation_record.path_items),
          "Items": list(invalidation_record.path_items),
        },
        "CallerReference": invalidation_record.caller_reference,
      },
    }

  def _build_invalidation_summary_object(
    self,
    invalidation_record: _InvalidationRecord,
  ) -> dict[str, typing.Any]:
    """Return one list_invalidations summary row."""

    return {
      "Id": invalidation_record.invalidation_id,
      "Status": invalidation_record.status,
      "CreateTime": invalidation_record.create_time,
    }