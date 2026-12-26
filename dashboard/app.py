import json
import numpy as np
import pandas as pd
import streamlit as st
from pyhive import hive
from kafka import KafkaConsumer, TopicPartition

st.set_page_config(page_title="Big Data et IA : declarations politiques", layout="wide")

DB = "liar_db"
TOPIC = "debat"
FIABLE = ("true", "mostly-true")


def connexion_hive():
    return hive.Connection(host="hive-server", port=10000, username="root", database=DB)


def requete(sql):
    """SELECT simple sur Hive (sans agregation : pas de job MapReduce)."""
    conn = connexion_hive()
    try:
        df = pd.read_sql(sql, conn)
    finally:
        conn.close()
    df.columns = [c.split(".")[-1] for c in df.columns]
    return df


@st.cache_data(ttl=300, show_spinner=False)
def table(nom, limite=None):
    return requete(f"SELECT * FROM {nom}" + (f" LIMIT {limite}" if limite else ""))


def messages_kafka(max_msgs=30, topic=TOPIC):
    """Lit les derniers messages d'un sujet Kafka (lecture seule, sans groupe)."""
    c = KafkaConsumer(bootstrap_servers="kafka:9092", group_id=None, enable_auto_commit=False,
                      consumer_timeout_ms=1500,
                      value_deserializer=lambda v: json.loads(v.decode("utf-8")))
    try:
        tp = TopicPartition(topic, 0)
        c.assign([tp])
        fin = c.end_offsets([tp])[tp]
        debut = max(0, fin - max_msgs)
        c.seek(tp, debut)
        msgs = []
        if fin > debut:
            for m in c:
                v = m.value
                v["offset"] = m.offset
                msgs.append(v)
                if m.offset >= fin - 1:
                    break
        return msgs, fin
    finally:
        c.close()


st.title("Les solutions Big Data au service de l'IA")
st.caption("Analyse de declarations politiques americaines (LIAR / PolitiFact) : "
           "Sqoop, Pig, Hive, Spark, Kafka, modele pre-entraine (inference seulement)")

onglets = st.tabs(["Architecture", "Pig vers Hive : 6 questions", "Bluesky en direct"])

# ------------------------------------------------------------------ 1. Architecture
with onglets[0]:
    st.subheader("Chaine de traitement")
    st.graphviz_chart("""
    digraph G {
      rankdir=LR; node [shape=box, style="rounded,filled", fillcolor="#eef3fb", fontname="Helvetica"];
      MySQL [label="MySQL\\ntable liar\\n12 836 lignes"];
      Sqoop; HDFS [label="HDFS\\ndonnees brutes"];
      Pig [label="Pig\\n6 questions"];
      Hive [label="Hive\\n6 tables de resultats"];
      Spark [label="Spark\\n+ modele pre-entraine"];
      Kafka [label="Kafka\\ndebat simule"];
      Decision [label="Aide a la decision\\nscore de risque", fillcolor="#fdf1d8"];
      MySQL -> Sqoop -> HDFS -> Pig -> Hive -> Spark -> Decision;
      Kafka -> Spark [label="temps reel"];
    }
    """)
    c1, c2, c3 = st.columns(3)
    c1.metric("Declarations (LIAR)", "12 836")
    c2.metric("Tables de resultats dans Hive", "6")
    c3.metric("Entrainement effectue", "aucun")
    st.markdown("""
**Regles du projet**
- Fiable : `true`, `mostly-true`. Douteux : `barely-true`, `false`, `pants-fire`.
- `half-true` (2 638 declarations) est exclu de l'evaluation binaire.
- Seul le texte de la declaration est donne au modele : ni orateur, ni parti, ni historique.
- Hive ne stocke que les nouvelles tables de resultats, pas les donnees brutes.
- Aucun nettoyage des donnees.
""")

# ------------------------------------------------------------------ 2. Pig -> Hive
QUESTIONS = {
    "1. label_distribution": ("label_distribution",
        "Quelle est la repartition des declarations par label, et dans quelle categorie tombe chaque label ?"),
    "2. party_analysis": ("party_analysis",
        "Quel est le profil de veracite de chaque parti politique ?"),
    "3. speaker_analysis": ("speaker_analysis",
        "Quel est le pourcentage de declarations douteuses de chaque orateur (au moins 10 declarations) ?"),
    "4. subject_analysis": ("subject_analysis",
        "Quels sujets concentrent le plus de declarations douteuses ? (TOKENIZE + FLATTEN)"),
    "5. political_statements_analysis": ("political_statements_analysis",
        "Quelles sont les declarations politiques, leurs categories de veracite et leurs informations contextuelles ?"),
    "6. speaker_history_analysis": ("speaker_history_analysis",
        "L'historique passe d'un orateur est-il lie a la veracite de sa declaration actuelle ? (exploratoire)"),
}
with onglets[1]:
    choix = st.radio("Question Pig", list(QUESTIONS), horizontal=True)
    nom, enonce = QUESTIONS[choix]
    st.markdown(f"**Question :** {enonce}")
    st.markdown(f"**Table Hive :** `{DB}.{nom}`")
    try:
        df = table(nom, 500 if nom == "political_statements_analysis" else None)
        st.dataframe(df, use_container_width=True, height=330)
        if nom == "label_distribution":
            st.bar_chart(df.set_index("label")["nb"])
        elif nom in ("party_analysis", "speaker_analysis", "subject_analysis"):
            cle = df.columns[0]
            d = df[df["nb_total"] >= 30].sort_values("pct_douteux", ascending=False).head(15)
            st.markdown("**Pourcentage de douteux** (entites avec au moins 30 declarations, top 15)")
            st.bar_chart(d.set_index(cle)["pct_douteux"])
        elif nom == "speaker_history_analysis":
            st.markdown("**Part de douteux dans l'historique de l'orateur, par label de la declaration**")
            st.bar_chart(df.set_index("label")["moy_pct_douteux_historique"])
        st.caption(f"{len(df)} lignes affichees")
    except Exception as e:
        st.error(f"Lecture Hive impossible : {e}")

# ------------------------------------------------------------------ 3. Bluesky en direct
with onglets[2]:
    st.subheader("Bluesky en direct : de vrais posts juges par le modele")
    st.markdown("**Chaine :** **Bluesky Jetstream** (flux public) → producteur → **Kafka** (sujet `bluesky`) "
                "→ **Spark Streaming** + modele pre-entraine → table Hive `bluesky_resultats` → cette page.")
    st.caption("Il n'y a aucune etiquette de verite sur Bluesky : le resultat est un score de risque "
               "indicatif du modele (il juge le style du texte, pas les faits). "
               "Posts publics non moderes : le contenu peut etre choquant.")

    @st.fragment(run_every=3)
    def bluesky():
        try:
            msgs, fin = messages_kafka(30, "bluesky")
            kafka_ok = True
        except Exception as e:
            msgs, fin, kafka_ok = [], 0, False
            st.warning(f"Sujet Kafka 'bluesky' inaccessible ou absent : {type(e).__name__}")

        try:
            res = requete("SELECT uri, keyword, text, created_at, score_risque, prediction "
                          "FROM bluesky_resultats")
            res = res.drop_duplicates(subset=["uri"], keep="last")
        except Exception:
            res = pd.DataFrame(columns=["uri", "keyword", "text", "created_at",
                                        "score_risque", "prediction"])

        part = (res["prediction"] == "douteux").mean() * 100 if len(res) else 0.0
        c1, c2, c3 = st.columns(3)
        c1.metric("Messages dans Kafka (sujet bluesky)", fin if kafka_ok else "-")
        c2.metric("Posts juges par Spark", len(res))
        c3.metric("Part jugee douteuse", f"{part:.0f} %")

        if res.empty:
            st.info("En attente de posts juges... lance Spark Streaming (s7) et le producteur Bluesky.")
            return

        g1, g2 = st.columns([1, 2])
        with g1:
            st.markdown("#### Par mot-cle")
            repartition = pd.crosstab(res["keyword"], res["prediction"])
            st.bar_chart(repartition)
        with g2:
            st.markdown("#### Derniers posts juges")
            derniers = res.sort_values("created_at", ascending=False).head(15).copy()
            derniers["text"] = derniers["text"].str.slice(0, 200)
            derniers["prediction"] = derniers["prediction"].str.upper()
            st.dataframe(derniers[["created_at", "keyword", "prediction", "score_risque", "text"]],
                         use_container_width=True, height=340, hide_index=True)

    bluesky()
