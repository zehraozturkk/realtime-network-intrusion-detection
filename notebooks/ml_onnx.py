"""Eğitilmiş Spark MLlib PipelineModel'ini (log1p → VectorAssembler → StandardScaler → LogisticRegression)
ONNX dosyasına çevirir. Flink'teki Java UDF (flink_udf/) bu dosyayı ONNX Runtime ile yükler (karşılaştırmadaki Python UDF de).

onnxmltools'un Spark çeviricisi SQLTransformer adımını desteklemediği için grafik, pipeline'ın kendi
öğrenilmiş parametrelerinden (ölçekleyicinin ortalama/std'si, LR'nin katsayıları ve sabiti) kurulur:

    x[n, 18] ─ Add(1) ─ Log ─ Sub(ortalama) ─ Div(std) ─ MatMul(w) ─ Add(b) ─ Sigmoid ─→ olasilik[n, 1]

Spark'ın StandardScaler'ı std = 0 olan (sabit) özelliğe 0 verir; grafikte o özelliğin std'si 1, katsayısı 0
yapılarak aynı sonuç elde edilir. Doğruluk ml_model_disa_aktar.py'de Spark'ın kendi tahminiyle karşılaştırılarak
kontrol edilir.
"""
import numpy as np
import onnx
from onnx import TensorProto, helper, numpy_helper

OPSET = 17      # onnxruntime 1.16+ ile çalışır
IR_SURUM = 9


def pipeline_onnx(model, ozellikler, ad, esik_olasilik):
    """model: PipelineModel (stages = [SQLTransformer, VectorAssembler, StandardScalerModel, LogisticRegressionModel])."""
    olcek, lr = model.stages[2], model.stages[3]
    ort = olcek.mean.toArray().astype(np.float64)
    std = olcek.std.toArray().astype(np.float64)
    w = lr.coefficients.toArray().astype(np.float64)
    sabit = np.array([lr.intercept], dtype=np.float64)
    sifir = std == 0
    std = np.where(sifir, 1.0, std)
    w = np.where(sifir, 0.0, w)

    n = len(ozellikler)
    sabitler = [
        numpy_helper.from_array(np.array([1.0]), "bir"),
        numpy_helper.from_array(ort, "ortalama"),
        numpy_helper.from_array(std, "std"),
        numpy_helper.from_array(w.reshape(n, 1), "katsayi"),
        numpy_helper.from_array(sabit, "sabit"),
    ]
    dugumler = [
        helper.make_node("Add", ["x", "bir"], ["x1"], name="arti_bir"),
        helper.make_node("Log", ["x1"], ["lx"], name="log1p"),
        helper.make_node("Sub", ["lx", "ortalama"], ["merkez"], name="ortalama_cikar"),
        helper.make_node("Div", ["merkez", "std"], ["z"], name="std_bol"),
        helper.make_node("MatMul", ["z", "katsayi"], ["wz"], name="agirlikli_toplam"),
        helper.make_node("Add", ["wz", "sabit"], ["logit"], name="sabit_ekle"),
        helper.make_node("Sigmoid", ["logit"], ["olasilik"], name="sigmoid"),
    ]
    graf = helper.make_graph(
        dugumler, ad,
        inputs=[helper.make_tensor_value_info("x", TensorProto.DOUBLE, ["n", n])],
        outputs=[helper.make_tensor_value_info("olasilik", TensorProto.DOUBLE, ["n", 1])],
        initializer=sabitler)
    m = helper.make_model(graf, producer_name="spark-mllib-pipeline",
                          opset_imports=[helper.make_opsetid("", OPSET)])
    m.ir_version = IR_SURUM
    m.doc_string = "Spark MLlib LogisticRegression (log1p + StandardScaler) — " + ad
    for k, v in {"ozellikler": ",".join(ozellikler), "esik_olasilik": repr(float(esik_olasilik))}.items():
        p = m.metadata_props.add()
        p.key, p.value = k, v
    onnx.checker.check_model(m)
    return m
