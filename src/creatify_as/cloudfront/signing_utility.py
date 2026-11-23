"""CloudFront URL signing helpers for tests (wraps botocore CloudFrontSigner)."""

import datetime
import typing
import urllib.parse

import botocore.signers


def _build_rsa_signer_from_private_key_pem(private_key_pem: str) -> typing.Callable[[bytes], bytes]:
  """Return an RSA signer callable for botocore CloudFrontSigner (SHA-1)."""

  def rsa_signer(message: bytes) -> bytes:
    try:
      import cryptography.hazmat.primitives.hashes
      import cryptography.hazmat.primitives.serialization
      import cryptography.hazmat.primitives.asymmetric.padding
    except ImportError as import_error:
      raise ValueError(
        "CloudFront URL signing requires the cryptography package; install cryptography",
      ) from import_error

    private_key = cryptography.hazmat.primitives.serialization.load_pem_private_key(
      private_key_pem.encode("utf-8"),
      password=None,
    )

    return private_key.sign(
      message,
      cryptography.hazmat.primitives.asymmetric.padding.PKCS1v15(),
      cryptography.hazmat.primitives.hashes.SHA1(),
    )

  return rsa_signer


def _build_resource_url(distribution_domain_name: str, object_url_path: str) -> str:
  """Return the HTTPS URL CloudFront signs for one object path."""

  if not object_url_path.startswith("/"):
    object_url_path = "/{object_url_path}".format(object_url_path=object_url_path)

  return "https://{distribution_domain_name}{object_url_path}".format(
    distribution_domain_name=distribution_domain_name,
    object_url_path=object_url_path,
  )


def build_canned_signed_url(
  *,
  distribution_domain_name: str,
  object_url_path: str,
  key_pair_id: str,
  private_key_pem: str,
  expires_at_epoch: int,
) -> str:
  """Return a canned-policy signed CloudFront URL expiring at *expires_at_epoch*."""

  resource_url = _build_resource_url(distribution_domain_name, object_url_path)
  rsa_signer = _build_rsa_signer_from_private_key_pem(private_key_pem)
  cloudfront_signer = botocore.signers.CloudFrontSigner(key_pair_id, rsa_signer)
  expires_at_utc = datetime.datetime.fromtimestamp(expires_at_epoch, tz=datetime.timezone.utc)

  return cloudfront_signer.generate_presigned_url(resource_url, date_less_than=expires_at_utc)


def build_custom_policy_signed_url(
  *,
  distribution_domain_name: str,
  object_url_path: str,
  key_pair_id: str,
  private_key_pem: str,
  expires_at_epoch: int,
) -> str:
  """Return a custom-policy signed CloudFront URL for Range-friendly tests."""

  resource_url = _build_resource_url(distribution_domain_name, object_url_path)
  rsa_signer = _build_rsa_signer_from_private_key_pem(private_key_pem)
  cloudfront_signer = botocore.signers.CloudFrontSigner(key_pair_id, rsa_signer)
  expires_at_utc = datetime.datetime.fromtimestamp(expires_at_epoch, tz=datetime.timezone.utc)
  policy_text = cloudfront_signer.build_policy(resource_url, expires_at_utc)

  return cloudfront_signer.generate_presigned_url(resource_url, policy=policy_text)


def parse_signed_url_query_parameters(signed_url: str) -> dict[str, str]:
  """Return query parameters from a signed CloudFront URL for lightweight test assertions."""

  parsed_url = urllib.parse.urlparse(signed_url)
  query_items = urllib.parse.parse_qs(parsed_url.query, keep_blank_values=True)

  return {
    query_name: query_values[0]
    for query_name, query_values in query_items.items()
    if len(query_values) > 0
  }