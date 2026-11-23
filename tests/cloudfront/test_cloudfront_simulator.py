"""Unit tests for CloudFront simulator semantics."""

import pytest
from botocore.exceptions import ClientError

import creatify_as.cloudfront.simulator
import creatify_as.cloudfront.signing_utility
import creatify_as.cloudfront.fixture_keys


@pytest.fixture
def simulator() -> creatify_as.cloudfront.simulator.CloudFrontSimulator:
  return creatify_as.cloudfront.simulator.CloudFrontSimulator(
    config=creatify_as.cloudfront.simulator.CloudFrontSimulatorConfig(),
    sleep_fn=lambda seconds: None,
    time_fn=lambda: 1_700_000_000.0,
  )


def test_create_invalidation_records_paths_and_completes_synchronously(
  simulator: creatify_as.cloudfront.simulator.CloudFrontSimulator,
) -> None:
  distribution_id = simulator.seed_distribution(
    distribution_id="E1234TEST",
    alias_hostnames=["knowledgeable.example.com"],
    origin_domain_name="example-bucket.s3.amazonaws.com",
  )

  create_response = simulator.create_invalidation(
    distribution_id=distribution_id,
    invalidation_batch={
      "Paths": {
        "Quantity": 1,
        "Items": ["/*"],
      },
      "CallerReference": "deploy-test",
    },
  )

  invalidation_id = create_response["Invalidation"]["Id"]

  get_response = simulator.get_invalidation(
    distribution_id=distribution_id,
    invalidation_id=invalidation_id,
  )

  list_response = simulator.list_invalidations(distribution_id=distribution_id)

  assert \
    create_response["Invalidation"]["Status"] == "Completed", \
    "sync invalidations should complete before create_invalidation returns"
  assert \
    get_response["Invalidation"]["InvalidationBatch"]["Paths"]["Items"] == ["/*"], \
    "get_invalidation should return stored path items"
  assert \
    list_response["InvalidationList"]["Quantity"] == 1, \
    "list_invalidations should include the new invalidation"


def test_create_invalidation_raises_when_distribution_missing(
  simulator: creatify_as.cloudfront.simulator.CloudFrontSimulator,
) -> None:
  with pytest.raises(ClientError) as error_info:
    simulator.create_invalidation(
      distribution_id="ENOTFOUND",
      invalidation_batch={
        "Paths": {
          "Quantity": 1,
          "Items": ["/index.html"],
        },
      },
    )

  assert \
    error_info.value.response["Error"]["Code"] == "NoSuchDistribution", \
    "missing distribution should raise NoSuchDistribution"


def test_list_distributions_filters_by_alias_hostname(
  simulator: creatify_as.cloudfront.simulator.CloudFrontSimulator,
) -> None:
  simulator.seed_distribution(
    distribution_id="E111",
    alias_hostnames=["one.example.com"],
    origin_domain_name="bucket-one.s3.amazonaws.com",
  )
  simulator.seed_distribution(
    distribution_id="E222",
    alias_hostnames=["two.example.com"],
    origin_domain_name="bucket-two.s3.amazonaws.com",
  )

  filtered = simulator.list_distributions(alias_hostname_filter="two.example.com")

  assert \
    len(filtered["DistributionList"]["Items"]) == 1, \
    "alias filter should return matching distributions only"
  assert \
    filtered["DistributionList"]["Items"][0]["Id"] == "E222", \
    "filtered list should return the distribution with the matching alias"


def test_generate_signed_url_includes_query_parameters(
  simulator: creatify_as.cloudfront.simulator.CloudFrontSimulator,
) -> None:
  distribution_id = simulator.seed_distribution(
    distribution_id="E333",
    alias_hostnames=[],
    origin_domain_name="media-bucket.s3.amazonaws.com",
    trusted_key_pair_id=creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_KEY_PAIR_ID,
    private_key_pem=creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_PRIVATE_KEY_PEM,
  )

  signed_url = simulator.generate_signed_url_for_distribution(
    distribution_id=distribution_id,
    object_url_path="/curriculum/content/node-1/video.mp4",
    expires_in_seconds=3600,
  )

  query_parameters = creatify_as.cloudfront.signing_utility.parse_signed_url_query_parameters(signed_url)

  assert \
    "/curriculum/content/node-1/video.mp4" in signed_url, \
    "signed URL should include the object path"
  assert \
    "Expires" in query_parameters and "Signature" in query_parameters, \
    "canned signed URL should include Expires and Signature query parameters"
  assert \
    query_parameters["Key-Pair-Id"] == creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_KEY_PAIR_ID, \
    "signed URL should include the trusted key pair ID"