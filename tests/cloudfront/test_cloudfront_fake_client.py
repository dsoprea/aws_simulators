"""Unit tests for boto-shaped FakeCloudFrontClient."""

import creatify_as.cloudfront.fake_client
import creatify_as.cloudfront.simulator


def test_fake_client_maps_boto_parameter_names() -> None:
  simulator = creatify_as.cloudfront.simulator.CloudFrontSimulator(
    sleep_fn=lambda seconds: None,
  )
  client = creatify_as.cloudfront.fake_client.FakeCloudFrontClient(
    simulator,
    region_name="us-east-1",
  )

  distribution_id = simulator.seed_distribution(
    distribution_id="EABC123",
    alias_hostnames=["app.example.com"],
    origin_domain_name="website-bucket.s3.amazonaws.com",
  )

  invalidation_response = client.create_invalidation(
    DistributionId=distribution_id,
    InvalidationBatch={
      "Paths": {
        "Quantity": 1,
        "Items": ["/*"],
      },
    },
  )

  distribution_response = client.get_distribution(Id=distribution_id)

  assert client.meta.region_name == "us-east-1"
  assert len(client.create_invalidation_calls) == 1
  assert client.create_invalidation_calls[0]["DistributionId"] == distribution_id
  assert invalidation_response["Invalidation"]["Status"] == "Completed"
  assert distribution_response["Distribution"]["DomainName"] == "eabc123.cloudfront.net"