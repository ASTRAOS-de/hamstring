import math
import numpy as np
import unittest
from unittest.mock import MagicMock, patch, call
from pandas.testing import assert_frame_equal
from datetime import datetime, timedelta

import os
import sys

sys.path.append(os.getcwd())

from src.detector.plugins.domainator_detector import DomainatorDetector
from src.base.data_classes.batch import Batch
from src.detector.plugins.domainator_utils import (
    DOMAINATOR_FEATURE_COLUMNS,
    get_domainator_features,
)


DEFAULT_DATA = {
    "src_ip": "192.168.0.167",
    "dns_ip": "10.10.0.10",
    "response_ip": "252.79.173.222",
    "ts": "2011-08-17T14:32:02",
    "status": "NXDOMAIN",
    "domain_name": "IF356gEnJHPdRxnkDId4RDUSgtqxx9I+pZ5n1V53MdghOGQncZWAQgAPRx3kswi.750jnH6iSqmiAAeyDUMX0W6SHGpVsVsKSX8ZkKYDs0GFh/9qU5N9cwl00XSD8ID.NNhBdHZIb7nc0hDQXFPlABDLbRwkJS38LZ8RMX4yUmR2Mb6YqTTJBn+nUcB9P+v.jBQdwdS53XV9W2p1BHjh.16.f.1.6037.tunnel.example.org",
    "record_type": "A",
    "size": "100b",
}


class TestDomainatorDetector(unittest.TestCase):
    def setUp(self):
        patcher = patch("src.detector.plugins.domainator_detector.logger")
        self.mock_logger = patcher.start()
        self.addCleanup(patcher.stop)

    def _create_detector(
        self,
        mock_kafka_handler=None,
        mock_clickhouse=None,
        detector_config_overrides=None,
    ):
        """Helper method to create a DomainatorDetector instance with proper mocks."""
        if mock_kafka_handler is None:
            mock_kafka_handler = MagicMock()
        if mock_clickhouse is None:
            mock_clickhouse = MagicMock()

        detector_config = {
            "name": "domainator_detector",
            "detector_module_name": "domainator_detector",
            "detector_class_name": "DomainatorDetector",
            "model": "rf",
            "checksum": "9d86d66b4976c9b325bed0934a9a9eb3a20960b08be9afe491454624cc0aaa6c",
            "base_url": "https://heibox.uni-heidelberg.de/d/0d5cbcbe16cd46a58021/",
            "threshold": 0.005,
        }
        if detector_config_overrides:
            detector_config.update(detector_config_overrides)

        with patch(
            "src.detector.detector.ExactlyOnceKafkaConsumeHandler",
            return_value=mock_kafka_handler,
        ), patch(
            "src.detector.detector.ClickHouseKafkaSender", return_value=mock_clickhouse
        ), patch.object(
            DomainatorDetector, "_get_model", return_value=(MagicMock(), MagicMock())
        ):

            detector = DomainatorDetector(
                detector_config, "test_topic", ["test_produce_topic"]
            )
            detector.model = MagicMock()
            detector.scaler = MagicMock()
            return detector

    def test_expiry_defaults_support_existing_config(self):
        detector = self._create_detector()

        self.assertEqual(detector.domain_expiration_hours, timedelta(hours=1))
        self.assertEqual(detector.expiry_check_interval, timedelta(hours=1))

    def test_expiry_settings_are_configurable(self):
        detector = self._create_detector(
            detector_config_overrides={
                "domain_expiration_hours": 2,
                "expiry_check_interval_hours": 0.25,
            }
        )

        self.assertEqual(detector.domain_expiration_hours, timedelta(hours=2))
        self.assertEqual(detector.expiry_check_interval, timedelta(minutes=15))

    def test_detect_empty_batch_does_not_start_expiry_clock(self):
        detector = self._create_detector()

        with patch.object(detector, "expire_stale_domains") as mock_expire:
            detector.detect()
            mock_expire.assert_not_called()

        self.assertIsNone(detector.latest_message_timestamp)
        self.assertIsNone(detector.latest_expiry_timestamp)
        self.assertEqual(detector.expire_stale_domains(), 0)
        self.assertEqual(detector.message_queues, {})

    def test_get_model_download_url(self):
        """Test that the model download URL is correctly formatted."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)
        # overwrite model here again to not interefere with other tests when using it globally
        detector.model = "rf"
        self.maxDiff = None
        expected_url = "https://heibox.uni-heidelberg.de/d/0d5cbcbe16cd46a58021/files/?p=%2Frf%2F9d86d66b4976c9b325bed0934a9a9eb3a20960b08be9afe491454624cc0aaa6c%2Frf.pickle&dl=1"
        self.assertEqual(detector.get_model_download_url(), expected_url)

    def test_detect(self):
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        sut = self._create_detector(mock_kafka, mock_ch)
        window_size = 4
        sut.requests_detect_threshold = window_size

        for _ in range(0, window_size, 1):
            sut.messages.append((DEFAULT_DATA))
        with patch(
            "src.detector.plugins.domainator_detector.DomainatorDetector.predict",
            return_value={"legitimate": 0.01, "malicious": 0.99},
        ):
            sut.detect()
            self.assertNotEqual([], sut.warnings)
            self.assertEqual(sut.warnings[0]["probability"], 0.99)

    def test_detect_snapshots_each_warning_request(self):
        sut = self._create_detector()

        domain_name = "example.org"
        sut.messages = [
            {
                **DEFAULT_DATA,
                "domain_name": f"subdomain-{index}.{domain_name}",
                "logline_id": str(index),
            }
            for index in range(5)
        ]
        sut.requests_detect_threshold = 3
        sut.max_window_requests = 5
        sut.max_window_cut = 1  # [0:1] is the same as [0]

        with patch.object(
            sut,
            "predict",
            return_value={"legitimate": 0.01, "malicious": 0.99},
        ):
            sut.detect()

        self.assertEqual(
            [
                ["0", "1", "2"],
                ["0", "1", "2", "3"],
                ["0", "1", "2", "3", "4"],
            ],
            [
                [message["logline_id"] for message in warning["request"]]
                for warning in sut.warnings
            ],
        )

        message_queues = sut.message_queues[DEFAULT_DATA["src_ip"]][domain_name]

        self.assertEqual(
            ["1", "2", "3", "4"],
            [message["logline_id"] for message in message_queues["messages"]],
        )

    def test_detect_uses_strict_majority_of_recent_windows_across_batches(self):
        sut = self._create_detector(
            detector_config_overrides={
                "threshold": 0.8,
                "vote_window_count": 10,
                "vote_threshold": 0.5,
            }
        )
        positive = {"legitimate": 0.1, "malicious": 0.9}
        negative = {"legitimate": 0.3, "malicious": 0.7}
        predictions = [negative] * 2 + [positive] * 5 + [negative] * 3
        predictions += [positive, negative, negative]
        messages = [{**DEFAULT_DATA, "logline_id": str(index)} for index in range(70)]

        with patch.object(sut, "predict", side_effect=predictions) as predict:
            for start, end, expected_score in [
                (0, 50, None),  # Nine windows have voted.
                (50, 55, None),  # Five of the first ten voted for tunneling.
                (55, 60, 0.6),
                (60, 65, 0.6),  # The latest vote is negative and the majority holds.
                (65, 70, None),  # The oldest positive vote leaves the history.
            ]:
                with self.subTest(end=end):
                    sut.messages = messages[start:end]
                    sut.detect()

                    if expected_score is None:
                        self.assertEqual(sut.warnings, [])
                    else:
                        self.assertEqual(len(sut.warnings), 1)
                        self.assertEqual(sut.warnings[0]["probability"], expected_score)
                        self.assertEqual(
                            sut.warnings[0]["request"], messages[end - 10 : end]
                        )
                    sut.clear_data()

        self.assertEqual(predict.call_count, len(predictions))

    def test_detect_keeps_vote_history_per_source_and_domain_until_expiry(self):
        sut = self._create_detector(detector_config_overrides={"vote_window_count": 2})
        first = {**DEFAULT_DATA, "domain_name": "a.example.org"}
        other_domain = {**first, "domain_name": "a.example.com"}
        other_source = {**first, "src_ip": "192.168.0.168"}
        later = {**first, "ts": "2011-08-17T17:00:00"}
        advance_clock = {**other_domain, "ts": later["ts"]}

        with patch.object(
            sut, "predict", return_value={"legitimate": 0.01, "malicious": 0.99}
        ):
            sut.messages = [first] * 10 + [other_domain] * 10 + [other_source] * 10
            sut.detect()
            self.assertEqual(sut.warnings, [])
            sut.clear_data()

            sut.messages = [advance_clock]
            sut.detect()
            self.assertEqual(sut.warnings, [])
            self.assertNotIn("example.org", sut.message_queues[first["src_ip"]])
            sut.clear_data()

            sut.messages = [later] * 10
            sut.detect()
            self.assertEqual(sut.warnings, [])

    def test_predict_calls_model(self):
        """Test that predict method correctly uses the model with features."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)
        detector.model.classes_ = ["legitimate", "malicious"]

        # Mock model prediction
        mock_prediction = np.array([[0.2, 0.8]])
        detector.model.predict_proba.return_value = mock_prediction

        # Test prediction
        message = [{"domain_name": "google.com"}, {"domain_name": "google.com"}]
        result = detector.predict(message)

        # Verify model was called once
        detector.model.predict_proba.assert_called_once()

        # Verify the argument was correct
        called_features = detector.model.predict_proba.call_args[0][0]
        expected_features = get_domainator_features(["google.com", "google.com"])
        assert_frame_equal(called_features, expected_features)

        # Verify prediction result
        np.testing.assert_array_equal(result["legitimate"], mock_prediction[0][0])
        np.testing.assert_array_equal(result["malicious"], mock_prediction[0][1])

    def test_predict_uses_domainator_feature_order(self):
        """Test that predict passes features in Domainator's generated order."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)
        detector.model.classes_ = ["legitimate", "malicious"]

        mock_prediction = np.array([[0.2, 0.8]])
        detector.model.predict_proba.return_value = mock_prediction
        detector.model.feature_names_in_ = np.array(
            list(reversed(DOMAINATOR_FEATURE_COLUMNS))
        )

        message = [
            {"domain_name": "a.example.com"},
            {"domain_name": "b.example.com"},
            {"domain_name": "c.example.com"},
        ]
        result = detector.predict(message)

        called_features = detector.model.predict_proba.call_args[0][0]
        self.assertEqual(
            called_features.columns.tolist(),
            DOMAINATOR_FEATURE_COLUMNS,
        )
        np.testing.assert_array_equal(result["legitimate"], mock_prediction[0][0])
        np.testing.assert_array_equal(result["malicious"], mock_prediction[0][1])

    def test_get_features_basic_attributes(self):
        """Test basic label features calculation."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)

        # Test with various 'google.com' subdomains
        features = get_domainator_features(
            ["sub1.google.com", "sub2.google.com", "sub3.google.com"]
        )

        # Basic features: label_length, label_max, label_average
        leven_dist = features.iloc[0, 0]  # Levenshtein distance
        jaro_dist = features.iloc[0, 1]  # Jaro distance
        lcs = features.iloc[0, 6]  # Longest common string

        self.assertEqual(leven_dist, 0.25)
        self.assertAlmostEqual(jaro_dist, 0.833, 3)  # Rounded to 3 decimal places
        self.assertEqual(lcs, 0.75)

    def test_get_features_empty_domains(self):
        """Test handling of empty domain strings."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)

        features = get_domainator_features(["", "", "", ""])

        # Basic features
        self.assertEqual(
            features.iloc[0, 0], 0.0
        )  # Levenshtein distance of empty strings is 1
        self.assertEqual(
            features.iloc[0, 1], 1.0
        )  # Jaro distance of empty strings is 1
        self.assertEqual(
            features.iloc[0, 2], 1.0
        )  # Jaro distance on the reverse empty strings is 1
        self.assertEqual(
            features.iloc[0, 3], 1.0
        )  # Jaro-Winkler distance of empty strings is 1
        self.assertEqual(
            features.iloc[0, 4], 1.0
        )  # Jaro-Winkler distance on the reverse empty strings is 1
        self.assertEqual(
            features.iloc[0, 5], 0.0
        )  # Longest common sequence of empty strings is 0
        self.assertEqual(
            features.iloc[0, 6], 0.0
        )  # Longest common string of empty strings is 0

    def test_get_features_single_same_character(self):
        """Test handling of single character domain."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)

        features = get_domainator_features(["a", "a", "a"])

        # Basic features
        self.assertEqual(
            features.iloc[0, 0], 0.0
        )  # Levenshtein distance of same strings is 0
        self.assertEqual(features.iloc[0, 1], 1.0)  # Jaro distance of same strings is 1
        self.assertEqual(
            features.iloc[0, 2], 1.0
        )  # Jaro distance on the reverse same strings is 1
        self.assertEqual(
            features.iloc[0, 3], 1.0
        )  # Jaro-Winkler distance of same strings is 1
        self.assertEqual(
            features.iloc[0, 4], 1.0
        )  # Jaro-Winkler distance on the reverse same strings is 1
        self.assertEqual(
            features.iloc[0, 5], 0.0
        )  # Longest common sequence of same strings is 0
        self.assertEqual(
            features.iloc[0, 6], 0.0
        )  # Longest common string of same strings is 0

    def test_get_features_feature_vector_shape(self):
        """Test that the feature vector has the expected shape."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)

        features = get_domainator_features(
            ["test.domain.com", "test.domain.com", "test.domain.com"]
        )

        expected_entropy = 7

        self.assertEqual(features.shape, (1, expected_entropy))
        self.assertEqual(features.columns.tolist(), DOMAINATOR_FEATURE_COLUMNS)

    def test_get_features_case_insensitivity(self):
        """Test that the statistical comparison is case-insensitive."""
        mock_kafka = MagicMock()
        mock_ch = MagicMock()
        detector = self._create_detector(mock_kafka, mock_ch)

        features_upper = get_domainator_features(
            ["DRIVE.GOOGLE.COM", "WORKSPACE.GOOGLE.COM"]
        )
        features_lower = get_domainator_features(
            ["drive.google.com", "workspace.google.com"]
        )

        # The comparison features should be identical regardless of case
        np.testing.assert_array_almost_equal(
            features_upper.to_numpy()[0],
            features_lower.to_numpy()[0],
            decimal=5,
        )

    def test_expire_stale_domains_removes_old_entries(self):
        """expire_stale_domains drops entries older than the threshold (strict >) and
        removes any source bucket that becomes empty as a result."""
        sut = self._create_detector()
        sut.latest_message_timestamp = datetime(2011, 8, 17, 16, 0, 0)
        sut.message_queues["1.1.1.1"]["fresh.com"] = {
            "timestamp": "2011-08-17T15:00:00",
            "message_domain": ["a.fresh.com"],
        }
        sut.message_queues["2.2.2.2"]["stale.com"] = {
            "timestamp": "2011-08-17T10:00:00",  # 6h old -> stale
            "message_domain": ["b.stale.com"],
        }

        removed = sut.expire_stale_domains()

        self.assertEqual(removed, 1)
        self.assertIn("1.1.1.1", sut.message_queues)
        self.assertIn("fresh.com", sut.message_queues["1.1.1.1"])
        self.assertNotIn("2.2.2.2", sut.message_queues)

    def test_expire_on_interval(self):
        """The check runs at most once every expiry_check_interval of data time."""
        sut = self._create_detector()
        sut.message_queues["1.1.1.1"]["a.com"] = {
            "timestamp": "2011-08-17T10:00:00",
            "message_domain": ["x.a.com"],
        }
        sut.latest_message_timestamp = datetime(2011, 8, 17, 10, 10, 0)

        with patch.object(sut, "expire_stale_domains", return_value=0) as mock_expire:

            sut.detect()
            # First run, latest_expiry_timestamp is still None
            self.assertEqual(mock_expire.call_count, 1)

            sut.latest_message_timestamp = datetime(2011, 8, 17, 10, 15, 0)  # +5m
            sut.detect()  # 5m < 15m -> skipped
            self.assertEqual(mock_expire.call_count, 1)
            self.assertEqual(
                sut.latest_expiry_timestamp, datetime(2011, 8, 17, 10, 10, 0)
            )

            sut.latest_message_timestamp = datetime(2011, 8, 17, 11, 15, 0)  # +1h15m
            sut.detect()
            self.assertEqual(mock_expire.call_count, 2)
            self.assertEqual(
                sut.latest_expiry_timestamp, datetime(2011, 8, 17, 11, 15, 0)
            )
