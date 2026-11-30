"""Eğitilmiş lojistik regresyonu tek bir SQL ifadesine çevirir. Bağımlılığı yok: Spark kümesindeki
driver (numpy kurulu değil) ve Flink SQL üretici aynı fonksiyonu kullanır."""


def logit_sql(m, kolon=lambda c: c):
    """Modeli tek bir SQL ifadesine çevirir: b + Σ w_i · (LN(1 + x_i) − μ_i) / σ_i.
    Flink SQL ve Spark SQL'de aynen çalışır. σ = 0 olan özellik (sabit) atlanır."""
    terimler = [f"{m['sabit']:.10g}"]
    for c, mu, sd, wi in zip(m["ozellikler"], m["ortalama"], m["std"], m["katsayi"]):
        if sd > 0 and wi != 0:
            terimler.append(f"({wi:.10g}) * ((LN(1 + CAST({kolon(c)} AS DOUBLE)) - ({mu:.10g})) / {sd:.10g})")
    return "\n      + ".join(terimler)
