"""Workflows Mistral d'Alexandre : premier-test et veille hebdo inondations."""

import asyncio
import signal
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from xml.etree import ElementTree

import mistralai.workflows as workflows
from mistralai.workflows.client import get_mistral_client
from pydantic import BaseModel


class PremierTestInput(BaseModel):
    name: str = "Alexandre"


class PremierTestOutput(BaseModel):
    message: str
    horodatage: str


@workflows.activity()
async def construire_message(name: str) -> tuple[str, str]:
    """Construit le message de test et l'horodatage."""
    message = f"Bonjour {name}, ton premier workflow Mistral tourne correctement."
    return message, datetime.now(UTC).isoformat()


@workflows.workflow.define(name="premier-test")
class PremierTestWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: PremierTestInput) -> PremierTestOutput:
        message, horodatage = await construire_message(input.name)
        return PremierTestOutput(message=message, horodatage=horodatage)


class VeilleInput(BaseModel):
    requete: str = "inondations Seine-Maritime"
    max_titres: int = 25


class VeilleOutput(BaseModel):
    requete: str
    nb_titres: int
    resume: str
    horodatage: str


@workflows.activity()
async def collecter_titres(requete: str, max_titres: int) -> list[str]:
    """Récupère les titres d'actualité depuis le flux RSS public de Google News."""
    url = (
        "https://news.google.com/rss/search?q="
        + urllib.parse.quote(requete)
        + "&hl=fr&gl=FR&ceid=FR:fr"
    )
    requete_http = urllib.request.Request(
        url, headers={"User-Agent": "Mozilla/5.0 (compatible; veille-workflow/1.0)"}
    )
    with urllib.request.urlopen(requete_http, timeout=20) as reponse:
        racine = ElementTree.fromstring(reponse.read())
    titres = [
        (element.findtext("title") or "").strip()
        for element in racine.iter("item")
    ]
    return titres[:max_titres]


@workflows.activity()
async def resumer_titres(requete: str, titres: list[str]) -> str:
    """Demande au modèle une synthèse en français des titres collectés."""
    client = get_mistral_client()
    texte_titres = "\n".join(f"- {titre}" for titre in titres[:20])
    reponse = await client.chat.complete_async(
        model="mistral-small-latest",
        messages=[
            {
                "role": "system",
                "content": (
                    "Tu rédiges une veille d'actualité en français pour un gestionnaire "
                    "de bassins versants en Seine-Maritime. Style factuel et bref. "
                    "Tu ne fabriques aucun fait absent des titres."
                ),
            },
            {
                "role": "user",
                "content": (
                    f"Voici les titres de presse récents pour la requête : {requete}.\n"
                    f"Rédige une synthèse de 5 à 10 phrases qui distingue les faits "
                    f"marquants du contexte, et signale si l'actualité est pauvre.\n\n"
                    f"{texte_titres}"
                ),
            },
        ],
    )
    return reponse.choices[0].message.content


@workflows.activity()
async def horodater() -> str:
    return datetime.now(UTC).isoformat()


@workflows.workflow.define(name="veille-inondations")
class VeilleInondationsWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: VeilleInput) -> VeilleOutput:
        titres = await collecter_titres(input.requete, input.max_titres)
        if titres:
            resume = await resumer_titres(input.requete, titres)
        else:
            resume = "Aucun titre d'actualité trouvé cette semaine pour cette requête."
        horodatage = await horodater()
        return VeilleOutput(
            requete=input.requete,
            nb_titres=len(titres),
            resume=resume,
            horodatage=horodatage,
        )


async def main() -> None:
    served = asyncio.current_task()

    def _stop(stop_signal: signal.Signals) -> None:
        if served is not None:
            served.cancel()

    loop = asyncio.get_running_loop()
    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(stop_signal, _stop, stop_signal)

    try:
        await workflows.run_worker([PremierTestWorkflow, VeilleInondationsWorkflow])
    except asyncio.CancelledError:
        print("Worker arrêté proprement.", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
