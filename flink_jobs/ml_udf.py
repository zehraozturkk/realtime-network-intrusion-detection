"""
Flink SQL'in çağırdığı ML çıkarım fonksiyonları (PyFlink Python UDF). Gömülü (embedded) çıkarım:
model ayrı bir servis değil, Flink görevinin yanındaki Python işçisinde çalışır.

  open() : görev başlarken ONNX model dosyası bir kez yüklenir (models/*.onnx, ml_model_disa_aktar.py üretir)
  eval() : pandas UDF — Flink satırları Arrow ile toplu (batch) gönderir, her kolon bir pandas Series gelir;
           18 özellik tek matrise dizilip onnxruntime ile tek çağrıda tahmin edilir → olasılık Series'i

SQL'de kayıt (detect_ml.sql):
  CREATE TEMPORARY SYSTEM FUNCTION dos_olasilik AS 'ml_udf.dos_olasilik' LANGUAGE PYTHON;
Özelliklerin sırası modelin eğitimdeki sırasıyla aynı olmalı (ml_hat.OZELLIKLER; ONNX metadata'sında da yazılı).
"""
import numpy as np
import pandas as pd
from pyflink.table import DataTypes
from pyflink.table.udf import ScalarFunction, udf

MODEL_KLASORU = "/opt/flink/models"


class OnnxOlasilik(ScalarFunction):
    def __init__(self, dosya):
        self.dosya = dosya

    def is_deterministic(self):
        # Model elbette deterministik; ama "deterministik" işaretliyken planlayıcı çağrıyı ifadelerin içine
        # kopyalıyor (WHERE p >= eşik ve SELECT 1000 * p ayrı ayrı) → model her pencere için iki kez çalışıyordu.
        # False ile çağrı tek bir PythonCalc'ta, satır başına bir kez yapılır.
        return False

    def open(self, function_context):
        import onnxruntime as ort
        ayar = ort.SessionOptions()
        # Her Flink slotu kendi Python işçisini açar; onnxruntime'ın kendi iş parçacığı havuzu
        # slotlarla çekirdek için yarışmasın
        ayar.intra_op_num_threads = 1
        ayar.inter_op_num_threads = 1
        self.oturum = ort.InferenceSession(f"{MODEL_KLASORU}/{self.dosya}", ayar,
                                           providers=["CPUExecutionProvider"])
        meta = self.oturum.get_modelmeta().custom_metadata_map
        self.n_ozellik = len(meta["ozellikler"].split(","))

    def eval(self, *kolonlar):
        if len(kolonlar) != self.n_ozellik:
            raise ValueError(f"{self.dosya}: {self.n_ozellik} özellik bekleniyordu, {len(kolonlar)} geldi")
        x = np.column_stack([pd.to_numeric(k, errors="coerce").to_numpy(np.float64, na_value=np.nan)
                             for k in kolonlar])
        return pd.Series(self.oturum.run(None, {"x": x})[0][:, 0])


dos_olasilik = udf(OnnxOlasilik("dos_lr.onnx"), result_type=DataTypes.DOUBLE(), func_type="pandas")
portscan_olasilik = udf(OnnxOlasilik("portscan_lr.onnx"), result_type=DataTypes.DOUBLE(), func_type="pandas")
