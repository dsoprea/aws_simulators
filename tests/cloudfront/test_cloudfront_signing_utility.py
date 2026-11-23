"""Unit tests for CloudFront URL signing helpers."""

import creatify_as.cloudfront.signing_utility
import creatify_as.cloudfront.fixture_keys


def test_build_canned_signed_url_includes_required_query_parameters() -> None:
  signed_url = creatify_as.cloudfront.signing_utility.build_canned_signed_url(
    distribution_domain_name="d111111abcdef8.cloudfront.net",
    object_url_path="/assets/app.js",
    key_pair_id=creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_KEY_PAIR_ID,
    private_key_pem=creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_PRIVATE_KEY_PEM,
    expires_at_epoch=1_700_003_600,
  )

  query_parameters = creatify_as.cloudfront.signing_utility.parse_signed_url_query_parameters(signed_url)

  assert \
    signed_url.startswith("https://d111111abcdef8.cloudfront.net/assets/app.js"), \
    "canned URL should target the distribution hostname and path"
  assert \
    query_parameters["Expires"] == "1700003600", \
    "Expires should match the epoch passed to build_canned_signed_url"
  assert \
    len(query_parameters["Signature"]) > 10, \
    "Signature should be a non-empty encoded value"
  assert \
    query_parameters["Key-Pair-Id"] == creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_KEY_PAIR_ID, \
    "Key-Pair-Id should match the signing key"


def test_build_custom_policy_signed_url_uses_policy_parameter() -> None:
  signed_url = creatify_as.cloudfront.signing_utility.build_custom_policy_signed_url(
    distribution_domain_name="d222222abcdef8.cloudfront.net",
    object_url_path="/media/video.mp4",
    key_pair_id=creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_KEY_PAIR_ID,
    private_key_pem=creatify_as.cloudfront.fixture_keys.CLOUDFRONT_TEST_PRIVATE_KEY_PEM,
    expires_at_epoch=1_700_010_000,
  )

  query_parameters = creatify_as.cloudfront.signing_utility.parse_signed_url_query_parameters(signed_url)

  assert \
    "Policy" in query_parameters, \
    "custom policy URL should include a Policy query parameter"
  assert \
    "Signature" in query_parameters, \
    "custom policy URL should include a Signature query parameter"