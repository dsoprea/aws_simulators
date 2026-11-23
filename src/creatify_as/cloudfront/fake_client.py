"""Boto-shaped CloudFront client backed by the CloudFront simulator."""

import typing

import creatify_as.cloudfront.simulator


class FakeCloudFrontClientMeta:
  """Minimal client.meta shim; CloudFront API clients use us-east-1."""

  def __init__(self, region_name: str) -> None:
    self.region_name = region_name


class FakeCloudFrontClient:
  """Delegates CloudFront control-plane calls to CloudFrontSimulator."""

  def __init__(
    self,
    simulator: creatify_as.cloudfront.simulator.CloudFrontSimulator,
    *,
    region_name: str = "us-east-1",
  ) -> None:
    self._simulator = simulator
    self._region_name = region_name
    self.meta = FakeCloudFrontClientMeta(region_name)
    self.create_invalidation_calls: list[dict[str, typing.Any]] = []
    self.get_invalidation_calls: list[dict[str, typing.Any]] = []
    self.list_invalidations_calls: list[dict[str, typing.Any]] = []
    self.get_distribution_calls: list[dict[str, typing.Any]] = []
    self.get_distribution_config_calls: list[dict[str, typing.Any]] = []
    self.list_distributions_calls: list[dict[str, typing.Any]] = []

  def create_invalidation(self, **keyword_arguments: typing.Any) -> dict[str, typing.Any]:
    """Create a cache invalidation for one distribution."""

    self.create_invalidation_calls.append(keyword_arguments)

    return self._simulator.create_invalidation(
      distribution_id=keyword_arguments["DistributionId"],
      invalidation_batch=keyword_arguments["InvalidationBatch"],
    )

  def get_invalidation(self, **keyword_arguments: typing.Any) -> dict[str, typing.Any]:
    """Return one invalidation."""

    self.get_invalidation_calls.append(keyword_arguments)

    return self._simulator.get_invalidation(
      distribution_id=keyword_arguments["DistributionId"],
      invalidation_id=keyword_arguments["Id"],
    )

  def list_invalidations(self, **keyword_arguments: typing.Any) -> dict[str, typing.Any]:
    """List invalidations for one distribution."""

    self.list_invalidations_calls.append(keyword_arguments)

    return self._simulator.list_invalidations(
      distribution_id=keyword_arguments["DistributionId"],
      marker=keyword_arguments.get("Marker"),
      max_items=keyword_arguments.get("MaxItems"),
    )

  def get_distribution(self, **keyword_arguments: typing.Any) -> dict[str, typing.Any]:
    """Return one distribution."""

    self.get_distribution_calls.append(keyword_arguments)

    return self._simulator.get_distribution(
      distribution_id=keyword_arguments["Id"],
    )

  def get_distribution_config(self, **keyword_arguments: typing.Any) -> dict[str, typing.Any]:
    """Return one distribution configuration."""

    self.get_distribution_config_calls.append(keyword_arguments)

    return self._simulator.get_distribution_config(
      distribution_id=keyword_arguments["Id"],
    )

  def list_distributions(self, **keyword_arguments: typing.Any) -> dict[str, typing.Any]:
    """List distributions (optional AliasHostnameFilter simulator extension)."""

    self.list_distributions_calls.append(keyword_arguments)

    return self._simulator.list_distributions(
      marker=keyword_arguments.get("Marker"),
      max_items=keyword_arguments.get("MaxItems"),
      alias_hostname_filter=keyword_arguments.get("AliasHostnameFilter"),
    )