import logging
import os

from catboost import CatBoostClassifier

logger = logging.getLogger(__name__)

os.environ["CUDA_VISIBLE_DEVICES"] = "-1"

THRESHOLD = 0.98


def load_model(path):
    logger.info("Loading model: %s", path)
    model = CatBoostClassifier()
    model.load_model(path)
    logger.info("Model loaded successfully")
    return model


def make_pred(model, processed_df):
    score = float(model.predict_proba(processed_df)[:, 1][0])
    fraud_flag = int(score > THRESHOLD)
    return score, fraud_flag
