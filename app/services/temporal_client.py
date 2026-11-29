from temporalio.client import Client, TLSConfig

from app.config import Settings


def _tls_config(settings: Settings) -> bool | TLSConfig | None:
    if settings.temporal_client_cert_path and settings.temporal_client_private_key_path:
        return TLSConfig(
            client_cert=settings.temporal_client_cert_path.read_bytes(),
            client_private_key=settings.temporal_client_private_key_path.read_bytes(),
            server_root_ca_cert=(
                settings.temporal_server_root_ca_path.read_bytes()
                if settings.temporal_server_root_ca_path
                else None
            ),
            domain=settings.temporal_tls_server_name,
        )
    if settings.temporal_tls or settings.temporal_api_key:
        return True
    if settings.temporal_server_root_ca_path or settings.temporal_tls_server_name:
        return TLSConfig(
            server_root_ca_cert=(
                settings.temporal_server_root_ca_path.read_bytes()
                if settings.temporal_server_root_ca_path
                else None
            ),
            domain=settings.temporal_tls_server_name,
        )
    return None


async def connect_temporal(settings: Settings) -> Client:
    return await Client.connect(
        settings.temporal_address,
        namespace=settings.temporal_namespace,
        api_key=settings.temporal_api_key.get_secret_value() if settings.temporal_api_key else None,
        tls=_tls_config(settings),
    )
