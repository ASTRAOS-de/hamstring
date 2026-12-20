from src.inspector.inspector import InspectorBase
import importlib
import os
import sys
from datetime import datetime, timedelta, timezone
import numpy as np
from streamad.util import StreamGenerator, CustomDS

# TODO: test all of this!
sys.path.append(os.getcwd())
from src.base.acceleration import apply_model_acceleration
from src.base.utils import setup_config
from src.base.log_config import get_logger

module_name = "data_inspection.inspector"
logger = get_logger(module_name)

config = setup_config()
VALID_UNIVARIATE_MODELS = [
    "KNNDetector",
    "SpotDetector",
    "SRDetector",
    "ZScoreDetector",
    "OCSVMDetector",
    "MadDetector",
    "SArimaDetector",
]

VALID_MULTIVARIATE_MODELS = [
    "xStreamDetector",
    "RShashDetector",
    "HSTreeDetector",
    "LodaDetector",
    "OCSVMDetector",
    "RrcfDetector",
]

VALID_ENSEMBLE_MODELS = ["WeightEnsemble", "VoteEnsemble"]

STATIC_ZEROS_UNIVARIATE = np.zeros((100, 1))
STATIC_ZEROS_MULTIVARIATE = np.zeros((100, 2))
DEFAULT_MAX_WINDOW_BINS = 6001


class StreamADInspector(InspectorBase):

    def __init__(self, consume_topic, produce_topics, config):
        self.max_window_bins = int(
            config.get("max_window_bins", DEFAULT_MAX_WINDOW_BINS)
        )
        if self.max_window_bins < 2:
            raise ValueError("max_window_bins must be at least 2")
        if config["time_range"] <= 0:
            raise ValueError("time_range must be positive")
        seconds = config.get("analysis_window_seconds")
        self.analysis_window = (
            timedelta(seconds=seconds) if seconds is not None else None
        )
        if self.analysis_window is not None and self.analysis_window <= timedelta(0):
            raise ValueError("analysis_window_seconds must be positive")
        super().__init__(consume_topic, produce_topics, config)
        self.ensemble_config = config["ensemble"]
        self._split_batch_suspicious: bool | None = None

    def subnet_is_suspicious(self) -> bool:
        if self._split_batch_suspicious is not None:
            return self._split_batch_suspicious
        return self._window_is_suspicious()

    def _window_is_suspicious(self) -> bool:
        if self.X is None or len(self.X) == 0:
            return False
        total_anomalies = np.count_nonzero(
            np.greater_equal(np.array(self.anomalies), self.score_threshold)
        )
        logger.info(f"{self.name}: {total_anomalies} anomalies found")
        return True if total_anomalies / len(self.X) > self.anomaly_threshold else False

    def _bin_indices(self, messages, begin_timestamp, end_timestamp):
        step = np.timedelta64(self.time_range, self.time_type)
        origin = np.datetime64(self._utc_timestamp(begin_timestamp))
        span = np.datetime64(self._utc_timestamp(end_timestamp)) - origin
        steps, remainder = divmod(span, step)
        bin_count = int(steps) + 1 + bool(remainder)
        if not 1 <= bin_count <= self.max_window_bins:
            raise ValueError("Invalid StreamAD analysis window size")

        timestamps = np.array(
            [
                self._utc_timestamp(datetime.fromisoformat(message["ts"]))
                for message in messages
            ],
            dtype="datetime64[us]",
        )
        indices = (timestamps - origin) // step
        valid = (indices >= 0) & (indices < bin_count)
        return bin_count, indices[valid], valid

    def _mean_packet_size(self, messages, begin_timestamp, end_timestamp):
        """Compute mean packet size per time bin, including zero for empty bins."""
        bin_count, indices, valid = self._bin_indices(
            messages, begin_timestamp, end_timestamp
        )
        sizes = np.array(
            [int(str(message["size"]).removesuffix("b")) for message in messages]
        )
        counts = np.bincount(indices, minlength=bin_count)
        size_sums = np.bincount(indices, weights=sizes[valid], minlength=bin_count)
        means = np.divide(size_sums, counts, out=np.zeros(bin_count), where=counts != 0)
        return means.reshape(-1, 1)

    def _count_errors(self, messages, begin_timestamp, end_timestamp):
        """Count every logline in its time bin, including zero for empty bins."""
        bin_count, indices, _ = self._bin_indices(
            messages, begin_timestamp, end_timestamp
        )
        return np.bincount(indices, minlength=bin_count).astype(float).reshape(-1, 1)

    def _get_models(self, models):
        if hasattr(self, "models") and self.models != None and self.models != []:
            logger.info("All models have been successfully loaded!")
            return self.models

        model_list = []
        for model in models:
            if self.mode == "univariate" or self.mode == "ensemble":
                logger.debug(f"Load Model: {model['model']} from {model['module']}.")
                if not model["model"] in VALID_UNIVARIATE_MODELS:
                    logger.error(
                        f"Model {models} is not a valid univariate or ensemble model."
                    )
                    raise NotImplementedError(
                        f"Model {models} is not a valid univariate or ensemble model."
                    )
            if self.mode == "multivariate":
                logger.debug(f"Load Model: {model['model']} from {model['module']}.")
                if not model["model"] in VALID_MULTIVARIATE_MODELS:
                    logger.error(f"Model {model} is not a valid multivariate model.")
                    raise NotImplementedError(
                        f"Model {model} is not a valid multivariate model."
                    )

            module = importlib.import_module(model["module"])
            module_model = getattr(module, model["model"])
            model_instance = module_model(**model["model_args"])
            model_list.append(
                apply_model_acceleration(
                    model_instance,
                    self.acceleration,
                    logger=logger,
                )
            )
        return model_list

    @staticmethod
    def _utc_timestamp(timestamp: datetime) -> datetime:
        if timestamp.tzinfo is None:
            return timestamp
        return timestamp.astimezone(timezone.utc).replace(tzinfo=None)

    def inspect_anomalies(self):
        self._split_batch_suspicious = None
        self.anomalies = []
        step = np.timedelta64(self.time_range, self.time_type)
        max_span = step * (self.max_window_bins - 1)
        if self.analysis_window is not None:
            max_span = min(max_span, np.timedelta64(self.analysis_window))

        events = sorted(
            (
                (self._utc_timestamp(datetime.fromisoformat(message["ts"])), message)
                for message in self.messages
            ),
            key=lambda event: event[0],
        )
        begin = self._utc_timestamp(self.begin_timestamp)
        end = self._utc_timestamp(self.end_timestamp)
        if events:
            begin = min(begin, events[0][0])
            end = max(end, events[-1][0])

        if np.datetime64(end) - np.datetime64(begin) <= max_span:
            self._inspect_window(self.messages, begin, end)
            return

        # Analyze only windows containing records. Keep the original batch for send_data().
        self._split_batch_suspicious = False
        window_start = 0
        while window_start < len(events):
            first = events[window_start][0]
            window_end = window_start + 1
            while (
                window_end < len(events)
                and np.datetime64(events[window_end][0]) - np.datetime64(first)
                <= max_span
            ):
                window_end += 1
            self.anomalies = []
            self._inspect_window(
                [message for _, message in events[window_start:window_end]],
                first,
                events[window_end - 1][0],
            )
            self._split_batch_suspicious |= self._window_is_suspicious()
            window_start = window_end

    def _inspect_window(self, messages, begin, end):
        match self.mode:
            case "univariate":
                self._inspect_univariate(messages, begin, end)
            case "multivariate":
                self._inspect_multivariate(messages, begin, end)
            case "ensemble":
                self._get_ensemble()
                self._inspect_ensemble(messages, begin, end)
            case _:
                logger.warning(f"Mode {self.mode} is not supported!")
                raise NotImplementedError(f"Mode {self.mode} is not supported!")

    def _inspect_multivariate(self, messages, begin, end):
        """
        Method to inspect multivariate data for anomalies using a StreamAD Model
        Errors are count in the time window and fit model to retrieve scores.

        Args:
            model (str): Model name (should be capable of handling multivariate data)

        """

        logger.debug("Inspecting data...")

        X_1 = self._mean_packet_size(messages, begin, end)
        X_2 = self._count_errors(messages, begin, end)

        self.X = np.concatenate((X_1, X_2), axis=1)

        # TODO Append zeros to avoid issues when model is reused.
        # self.X = np.vstack((STATIC_ZEROS_MULTIVARIATE, X))

        ds = CustomDS(self.X, self.X)
        stream = StreamGenerator(ds.data)

        for x in stream.iter_item():
            score = self.models[0].fit_score(x)
            # noqa
            if score != None:
                self.anomalies.append(score)
            else:
                self.anomalies.append(0)

    def _inspect_ensemble(self, messages, begin, end):
        """
        Method to inspect data for anomalies using ensembles of two StreamAD models
        Errors are count in the time window and fit model to retrieve scores.
        """
        self.X = self._count_errors(messages, begin, end)

        # TODO Append zeros to avoid issues when model is reused.
        # self.X = np.vstack((STATIC_ZEROS_UNIVARIATE, X))

        ds = CustomDS(self.X, self.X)
        stream = StreamGenerator(ds.data)

        for x in stream.iter_item():
            scores = []
            # Fit all models in ensemble
            for model in self.models:
                scores.append(model.fit_score(x))
            # TODO Calibrators are missing
            score = self.ensemble.ensemble(scores)
            # noqa
            if score != None:
                self.anomalies.append(score)
            else:
                self.anomalies.append(0)

    def _inspect_univariate(self, messages, begin, end):
        """Runs anomaly detection on given StreamAD Model on univariate data.
        Errors are count in the time window and fit model to retrieve scores.

        Args:
            model (str): StreamAD model name.
        """

        logger.debug("Inspecting data...")

        self.X = self._count_errors(messages, begin, end)

        # TODO Append zeros to avoid issues when model is reused.
        # self.X = np.vstack((STATIC_ZEROS_UNIVARIATE, X))

        ds = CustomDS(self.X, self.X)
        stream = StreamGenerator(ds.data)

        logger.info(f"trying to use the first of these models: {self.models}")

        for x in stream.iter_item():
            score = self.models[0].fit_score(x)
            # noqa
            if score is not None:
                self.anomalies.append(score)
            else:
                self.anomalies.append(0)

    def _get_ensemble(self):
        logger.debug(
            f"Load Model: {self.ensemble_config['model']} from {self.ensemble_config['module']}."
        )
        if not self.ensemble_config["model"] in VALID_ENSEMBLE_MODELS:
            logger.error(f"Model {self.ensemble_config} is not a valid ensemble model.")
            raise NotImplementedError(
                f"Model {self.ensemble_config} is not a valid ensemble model."
            )

        if hasattr(self, "ensemble") and self.ensemble != None:
            logger.info("Ensemble have been successfully loaded!")
            return

        module = importlib.import_module(self.ensemble_config["module"])
        module_model = getattr(module, self.ensemble_config["model"])
        self.ensemble = apply_model_acceleration(
            module_model(**self.ensemble_config["model_args"]),
            self.acceleration,
            logger=logger,
        )
