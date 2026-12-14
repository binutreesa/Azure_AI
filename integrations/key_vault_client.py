import logging

from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient


class KeyVaultClient:
	def __init__(self, key_vault_url):
		try:
			credential = DefaultAzureCredential()
			self.client = SecretClient(vault_url=key_vault_url, credential=credential)
			logging.info("Successfully initialized Key Vault client for %s", key_vault_url)
		except Exception as exc:
			logging.error("Failed to initialize Key Vault client: %s", exc)
			raise

	def get_secret(self, secret_name):
		try:
			secret = self.client.get_secret(secret_name)
			return secret.value
		except Exception as exc:
			logging.error("Failed to retrieve secret '%s': %s", secret_name, exc)
			return None

	def get_multiple_secrets(self, secret_names):
		secrets = {}
		for secret_name in secret_names:
			try:
				secrets[secret_name] = self.get_secret(secret_name)
			except Exception as exc:
				logging.warning("Failed to retrieve secret '%s': %s", secret_name, exc)
				secrets[secret_name] = None
		return secrets
