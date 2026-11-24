# Compara as entregas de um ensaio a partir dos registos e configurações.

from pathlib import Path
import sys

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.protocols.subcontrol.messages import Role
from tools.dashboard.experiment import DEFAULT_RUN, load_clients
from tools.validation import read_log, validate_logs


# Mostra a validação dos filtros estáticos e as contagens dos temporizados.
def main() -> None:
    st.set_page_config(page_title="Alertium · Logs")
    st.title("Entregas nos logs")
    path = st.text_input(
        "Pasta de resultados do ensaio",
        value=str(DEFAULT_RUN) if DEFAULT_RUN.is_dir() else "",
        help="Pasta criada por tools/core.py run, com pub*.conf, sub*.conf e os respetivos ficheiros .log.",
    )
    if not path.strip():
        return
    directory = Path(path.strip()).expanduser().resolve()
    try:
        publishers = load_clients(directory, "pub", Role.PUBLISHER)
        subscribers = load_clients(directory, "sub", Role.SUBSCRIBER)
        if not publishers or not subscribers:
            raise ValueError("A pasta deve conter pelo menos uma configuração de publicador e uma de subscritor.")
        static = {name: config for name, config in subscribers.items() if not config.actions}
        result = validate_logs(publishers, static) if static else None
        timed = []
        for name, config in subscribers.items():
            if config.actions:
                deliveries = read_log(config.log, name)
                timed.append({
                    "Subscritor": name,
                    "Entregas distintas": len(deliveries),
                    "Repetições": deliveries.total() - len(deliveries),
                })
    except (OSError, ValueError) as exc:
        st.error(str(exc))
        return

    if result is not None:
        deliveries = {
            "Subscritor": [row.identifier for row in result.subscribers],
            "Esperadas": [row.expected for row in result.subscribers],
            "Esperadas recebidas": [row.expected - row.missing for row in result.subscribers],
            "Em falta": [row.missing for row in result.subscribers],
            "Inesperadas": [row.unexpected for row in result.subscribers],
            "Repetições G1": [row.g1_repeats for row in result.subscribers],
            "Repetições G2": [row.g2_repeats for row in result.subscribers],
        }
        for error in result.publisher_errors:
            st.warning(error)
        if result.publisher_errors:
            st.caption("As entregas esperadas são calculadas a partir das publicações presentes nos logs de origem.")
        expected, received, missing = st.columns(3)
        expected.metric("Entregas esperadas", sum(deliveries["Esperadas"]))
        received.metric("Esperadas recebidas", sum(deliveries["Esperadas recebidas"]))
        missing.metric("Em falta", sum(deliveries["Em falta"]))

        st.subheader("Entregas por subscritor com filtros estáticos")
        st.bar_chart(deliveries, x="Subscritor", y=["Esperadas", "Esperadas recebidas"], y_label="Entregas distintas", stack=False)

        st.subheader("Faltas, entregas inesperadas e repetições")
        st.bar_chart(
            deliveries, x="Subscritor", y=["Em falta", "Inesperadas", "Repetições G1", "Repetições G2"],
            y_label="Ocorrências", stack=False,
        )
    if timed:
        st.subheader("Subscritores com ações temporizadas")
        st.caption("Contagens dos logs. Classificar faltas e QoS nestes subscritores exige saber quando o broker aplicou cada filtro.")
        st.dataframe(timed, hide_index=True)


if __name__ == "__main__":
    main()
