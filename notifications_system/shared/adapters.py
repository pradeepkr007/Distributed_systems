from abc import ABC, abstractmethod
import httpx


class DeliveryMessage:
    def __init__(
        self,
        delivery_id: str,
        notification_id: str,
        tenant_id: str,
        user_id: str,
        modality: str,
        recipient_contact: str,
        subject: str,
        body: str,
        priority: int,
        idempotency_key: str,
        provider_id: str,
        endpoint: str,
        timeout_ms: int = 3000,
    ):
        self.delivery_id = delivery_id
        self.notification_id = notification_id
        self.tracking_id = notification_id
        self.tenant_id = tenant_id
        self.user_id = user_id
        self.modality = modality
        self.recipient_contact = recipient_contact
        self.subject = subject
        self.body = body
        self.priority = priority
        self.idempotency_key = idempotency_key
        self.provider_id = provider_id
        self.endpoint = endpoint
        self.timeout_ms = timeout_ms


class ChannelAdapter(ABC):
    @abstractmethod
    def validate(self, message: DeliveryMessage) -> tuple[bool, str]:
        pass

    @abstractmethod
    def send(self, message: DeliveryMessage) -> dict:
        pass

    @abstractmethod
    def get_status(self, message: DeliveryMessage, provider_message_id: str) -> dict:
        pass


class HttpReceiverAdapter(ChannelAdapter):
    def __init__(self, expected_modality: str):
        self.expected_modality = expected_modality

    def validate(self, message: DeliveryMessage) -> tuple[bool, str]:
        if self.expected_modality == "EMAIL":
            if not message.recipient_contact or "@" not in message.recipient_contact:
                return False, "INVALID_EMAIL_ADDRESS"
        elif self.expected_modality == "SMS":
            if not message.recipient_contact or not message.recipient_contact.startswith("+"):
                return False, "INVALID_PHONE_NUMBER"
        elif self.expected_modality == "IN_APP":
            if not message.user_id:
                return False, "INVALID_USER_ID"
        return True, ""

    def send(self, message: DeliveryMessage) -> dict:
        payload = {
            "delivery_id": message.delivery_id,
            "notification_id": message.notification_id,
            "tracking_id": message.tracking_id,
            "tenant_id": message.tenant_id,
            "user_id": message.user_id,
            "modality": message.modality,
            "recipient": message.recipient_contact,
            "subject": message.subject,
            "body": message.body,
            "priority": message.priority,
            "idempotency_key": message.idempotency_key,
            "provider_id": message.provider_id,
        }
        timeout = max(0.5, message.timeout_ms / 1000.0)
        resp = httpx.post(message.endpoint, json=payload, timeout=timeout)
        return {
            "http_status": resp.status_code,
            "body": resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {"raw": resp.text},
        }

    def get_status(self, message: DeliveryMessage, provider_message_id: str) -> dict:
        base = message.endpoint.rsplit("/api/send", 1)[0]
        resp = httpx.get(f"{base}/api/status/{provider_message_id}", timeout=2.0)
        return resp.json()


class EmailAdapter(HttpReceiverAdapter):
    def __init__(self):
        super().__init__("EMAIL")


class SMSAdapter(HttpReceiverAdapter):
    def __init__(self):
        super().__init__("SMS")


class InAppAdapter(HttpReceiverAdapter):
    def __init__(self):
        super().__init__("IN_APP")


class ModalityRouter:
    def __init__(self):
        self.adapters: dict[str, ChannelAdapter] = {
            "EMAIL": EmailAdapter(),
            "SMS": SMSAdapter(),
            "IN_APP": InAppAdapter(),
        }

    def register_adapter(self, modality: str, adapter: ChannelAdapter):
        self.adapters[modality] = adapter

    def route(self, message: DeliveryMessage) -> dict:
        adapter = self.adapters.get(message.modality)
        if adapter is None:
            raise ValueError(f"Unsupported modality: {message.modality}")
        valid, err = adapter.validate(message)
        if not valid:
            return {"permanent_error": err}
        return adapter.send(message)
