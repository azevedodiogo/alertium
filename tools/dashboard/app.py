# Apresenta o encaminhamento entre brokers a partir de capturas de rede.

from pathlib import Path
import sys

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tools.dashboard.capture_analysis import load_brokers, measure_captures, selective_minimum
from tools.dashboard.experiment import DEFAULT_RUN


# Mostra o número de envios e o efeito dos IDs compactos por ligação.
def main() -> None:
    st.set_page_config(page_title="Alertium · Capturas")
    st.title("Encaminhamento nas capturas")
    path = st.text_input(
        "Pasta de resultados do ensaio",
        value=str(DEFAULT_RUN) if DEFAULT_RUN.is_dir() else "",
        help="Uma captura .pcap ou .pcapng por broker, com nomes como broker1-eth0.pcap.",
    )
    if not path.strip():
        return
    directory = Path(path.strip()).expanduser().resolve()
    try:
        brokers = load_brokers(directory)
        links = measure_captures(directory, brokers)
    except (OSError, ValueError) as exc:
        st.error(str(exc))
        return
    try:
        minimum = selective_minimum(directory, brokers)
    except (OSError, ValueError) as exc:
        st.warning(f"Mínimo seletivo indisponível. {exc}")
        minimum = None

    sent, retries = st.columns(2)
    sent.metric("FORWARD enviados", sum(row.forwards for row in links))
    retries.metric("Retransmissões", sum(row.retries for row in links))

    traffic = {
        "Ligação": [row.link for row in links],
        "FORWARD enviados": [row.forwards for row in links],
        "Retransmissões": [row.retries for row in links],
    }
    series = ["FORWARD enviados", "Retransmissões"]
    if minimum is not None:
        traffic["Mínimo seletivo"] = minimum
        series.insert(0, "Mínimo seletivo")
    st.subheader("Datagramas por ligação")
    st.bar_chart(traffic, x="Ligação", y=series, y_label="Datagramas", stack=False)
    st.caption("O total inclui as retransmissões e soma os dois sentidos de cada ligação.")
    if minimum is not None:
        st.caption("O mínimo seletivo vem da carga e dos filtros estáticos das configurações do ensaio.")
    else:
        st.caption("A comparação com o mínimo seletivo requer as configurações de um ensaio estático.")

    byte_series = ["Bytes observados"]
    if any(row.text_size is not None for row in links):
        byte_series.append("Bytes estimados em texto")
    sizes = {
        "Ligação": traffic["Ligação"],
        "Bytes observados": [row.size for row in links],
        "Bytes estimados em texto": [row.text_size for row in links],
    }
    st.subheader("Custo da codificação dos tópicos")
    st.bar_chart(sizes, x="Ligação", y=byte_series,
                 y_label="Bytes de FORWARD", stack=False)
    st.caption("A estimativa em texto conserva os mesmos envios e troca os IDs compactos pelo nome UTF-8 do tópico.")
    if any(row.text_size is None for row in links):
        st.info("A estimativa está indisponível nas ligações cujas capturas não incluem todas as declarações de tópicos usadas.")
    else:
        estimated = sum(row.text_size for row in links if row.text_size is not None)
        if estimated:
            savings = estimated - sum(row.size for row in links)
            st.metric("Bytes poupados", f"{savings:,} ({savings / estimated:.0%})".replace(",", " "))


if __name__ == "__main__":
    main()
