import unittest
from unittest.mock import Mock

from consumer import send_to_rejects, validate_message


class ValidateMessageTests(unittest.TestCase):
    def setUp(self):
        self.message = {
            "station_id": "paris",
            "measured_at": "2026-12-12T11:00:00Z",
            "temperature": 12.5,
            "humidity": 70,
            "wind_speed": 8.2,
        }

    def test_accepts_valid_message(self):
        self.assertEqual(validate_message(self.message), (True, ""))

    def test_rejects_non_object_json(self):
        self.assertEqual(
            validate_message(["paris"]),
            (False, "le message doit être un objet JSON"),
        )

    def test_rejects_null_json(self):
        self.assertEqual(
            validate_message(None),
            (False, "le message doit être un objet JSON"),
        )

    def test_rejects_timestamp_without_timezone(self):
        message = {**self.message, "measured_at": "2026-12-12T11:00:00"}
        self.assertEqual(
            validate_message(message),
            (False, "measured_at doit inclure un fuseau horaire"),
        )

    def test_rejects_non_finite_measurements(self):
        message = {**self.message, "temperature": float("nan")}
        self.assertEqual(
            validate_message(message),
            (False, "valeur numérique non finie"),
        )

    def test_rejects_boolean_as_measurement(self):
        message = {**self.message, "humidity": True}
        self.assertEqual(
            validate_message(message),
            (False, "valeur numérique invalide"),
        )

    def test_reject_publication_waits_for_delivery_confirmation(self):
        producer = Mock()
        producer.flush.return_value = 0

        send_to_rejects(producer, b"paris", b"invalid", "invalid payload")

        producer.flush.assert_called_once_with(timeout=10)

    def test_reject_publication_failure_is_reported(self):
        producer = Mock()

        def fail_delivery(timeout):
            callback = producer.produce.call_args.kwargs["callback"]
            callback(RuntimeError("broker unavailable"), None)
            return 0

        producer.flush.side_effect = fail_delivery
        with self.assertRaisesRegex(RuntimeError, "broker unavailable"):
            send_to_rejects(producer, b"paris", b"invalid", "invalid payload")


if __name__ == "__main__":
    unittest.main()
