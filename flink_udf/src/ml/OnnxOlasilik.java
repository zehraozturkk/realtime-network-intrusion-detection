package ml;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import java.util.Map;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.InputGroup;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * Flink SQL'in çağırdığı ML çıkarım fonksiyonu (Java UDF). Gömülü (embedded) çıkarım: model, Flink görevinin
 * kendi JVM'inde ONNX Runtime ile çalışır; ayrı süreç ya da ağ çağrısı yoktur.
 *
 *   open() : görev başlarken ONNX model dosyası bir kez yüklenir (models/*.onnx, ml_model_disa_aktar.py üretir)
 *   eval() : pencere satırının 18 özelliği → [1 x 18] tensör → olasılık
 *
 * SQL'de kayıt (detect_ml.sql):
 *   CREATE TEMPORARY SYSTEM FUNCTION dos_olasilik AS 'ml.DosOlasilik' LANGUAGE JAVA;
 * Özelliklerin sırası modelin eğitimdeki sırasıyla aynı olmalı (ml_hat.OZELLIKLER; ONNX metadata'sında yazılı).
 */
public abstract class OnnxOlasilik extends ScalarFunction {
    static final String MODEL_KLASORU = "/opt/flink/models";

    private final String dosya;
    private transient OrtEnvironment ortam;
    private transient OrtSession oturum;
    private transient String girdiAdi;
    private transient int nOzellik;

    protected OnnxOlasilik(String dosya) {
        this.dosya = dosya;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        ortam = OrtEnvironment.getEnvironment();
        try (OrtSession.SessionOptions ayar = new OrtSession.SessionOptions()) {
            // Her Flink slotu kendi oturumunu açar; ONNX Runtime'ın iş parçacığı havuzu slotlarla yarışmasın
            ayar.setIntraOpNumThreads(1);
            ayar.setInterOpNumThreads(1);
            oturum = ortam.createSession(MODEL_KLASORU + "/" + dosya, ayar);
        }
        girdiAdi = oturum.getInputNames().iterator().next();
        nOzellik = oturum.getMetadata().getCustomMetadata().get("ozellikler").split(",").length;
    }

    public Double eval(@DataTypeHint(inputGroup = InputGroup.ANY) Object... ozellik) throws OrtException {
        if (ozellik.length != nOzellik) {
            throw new IllegalArgumentException(dosya + ": " + nOzellik + " özellik bekleniyordu, " + ozellik.length + " geldi");
        }
        double[][] x = new double[1][nOzellik];
        for (int i = 0; i < nOzellik; i++) {
            x[0][i] = ozellik[i] == null ? Double.NaN : ((Number) ozellik[i]).doubleValue();
        }
        try (OnnxTensor t = OnnxTensor.createTensor(ortam, x);
             OrtSession.Result sonuc = oturum.run(Map.of(girdiAdi, t))) {
            return ((double[][]) sonuc.get(0).getValue())[0][0];
        }
    }

    /**
     * Model elbette deterministik; ama "deterministik" işaretliyken planlayıcı çağrıyı ifadelerin içine
     * kopyalıyor (WHERE p >= eşik ve SELECT 1000 * p ayrı ayrı) → model her pencere için iki kez çalışır.
     */
    @Override
    public boolean isDeterministic() {
        return false;
    }

    @Override
    public void close() throws Exception {
        if (oturum != null) {
            oturum.close();
        }
    }
}
