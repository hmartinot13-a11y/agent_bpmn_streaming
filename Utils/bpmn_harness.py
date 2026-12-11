from __future__ import annotations

import json
import os
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from openai import AsyncOpenAI

MAX_ITERATIONS = int(os.getenv("BPMN_MAX_ITERATIONS", "5"))
LLM_MODEL = os.getenv("LLM_MODEL", "qwen2.5-coder:14b")

BPMN_TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "validate_bpmn_xml",
            "description": (
                "Valide la syntaxe XML, les namespaces BPMN 2.0 et la structure "
                "minimale du diagramme BPMN (definitions, process, startEvent/task/endEvent)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "xml_content": {
                        "type": "string",
                        "description": "Le contenu XML BPMN 2.0 complet à valider.",
                    }
                },
                "required": ["xml_content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "compute_bpmn_layout",
            "description": (
                "Calcule ou complète les coordonnées géométriques BPMNDI (BPMNShape / BPMNEdge) "
                "d'un diagramme BPMN 2.0 valide."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "xml_content": {
                        "type": "string",
                        "description": "Le XML BPMN 2.0 valide sur lequel calculer le layout.",
                    }
                },
                "required": ["xml_content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "finalize_bpmn_diagram",
            "description": (
                "Finalise et marque le diagramme BPMN comme prêt une fois validé et mis en page."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "diagram_id": {
                        "type": "string",
                        "description": "Identifiant du processus ou diagramme BPMN.",
                    },
                    "xml_content": {
                        "type": "string",
                        "description": "Le XML BPMN 2.0 final validé et mis en page.",
                    },
                },
                "required": ["diagram_id", "xml_content"],
            },
        },
    },
]


@dataclass
class HarnessResult:
    valid: bool
    xml_content: str
    iterations: int
    validation_errors: list[str] = field(default_factory=list)
    finalized: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)


def extract_xml_payload(text: str) -> str:
    """Extrait un bloc XML propre depuis une réponse LLM (avec ou sans fences Markdown)."""
    cleaned = (text or "").strip()
    cleaned = re.sub(r"^```(?:xml|bpmn)?\s*", "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\s*```$", "", cleaned)
    cleaned = cleaned.removeprefix('"""').removesuffix('"""').strip()

    start = cleaned.find("<")
    end = cleaned.rfind(">")
    if start != -1 and end != -1 and end >= start:
        return cleaned[start : end + 1].strip()
    return cleaned


def local_validate_bpmn_schema(xml_content: str) -> tuple[bool, list[str]]:
    """Vérification structurelle de base côté worker (complémentaire à l'outil MCP)."""
    errors: list[str] = []
    candidate = extract_xml_payload(xml_content)

    if not candidate:
        return False, ["Le XML BPMN retourné est vide."]

    try:
        root = ET.fromstring(candidate)
    except ET.ParseError as exc:
        return False, [f"Erreur de parsing XML : {exc}"]

    local_names = {elem.tag.split("}")[-1] for elem in root.iter()}
    if not local_names.intersection({"definitions", "BPMNDiagram"}):
        errors.append("Racine BPMN 2.0 manquante ('definitions').")
    if "process" not in local_names:
        errors.append("Élément '<bpmn:process>' manquant dans le diagramme.")
    if not local_names.intersection({"startEvent", "task", "userTask", "serviceTask"}):
        errors.append("Aucun événement de démarrage ou tâche trouvé dans '<bpmn:process>'.")

    return len(errors) == 0, errors


async def retrieve_rag_context(
    mongo_db: Any,
    prompt: str,
    collection_name: str = "bpmn_rag_docs",
    limit: int = 3,
) -> str:
    """Récupère des exemples/règles BPMN pertinents depuis MongoDB pour enrichir le prompt."""
    if mongo_db is None or not prompt.strip():
        return ""

    collection = mongo_db[collection_name]
    docs: list[dict[str, Any]] = []

    # Tentative de recherche texte si un index texte existe, sinon repli sur les documents récents
    try:
        cursor = collection.find(
            {"$text": {"$search": prompt[:120]}},
            {"score": {"$meta": "textScore"}, "title": 1, "summary": 1, "bpmn_snippet": 1},
        ).sort([("score", {"$meta": "textScore"})]).limit(limit)
        docs = await cursor.to_list(length=limit)
    except Exception:
        cursor = collection.find(
            {},
            {"title": 1, "summary": 1, "bpmn_snippet": 1},
        ).limit(limit)
        docs = await cursor.to_list(length=limit)

    if not docs:
        return ""

    chunks: list[str] = []
    for idx, doc in enumerate(docs, start=1):
        title = doc.get("title") or f"Référence #{idx}"
        summary = (doc.get("summary") or "").strip()
        snippet = (doc.get("bpmn_snippet") or "").strip()
        part = f"### {title}\n{summary}"
        if snippet:
            part += f"\n```xml\n{snippet[:1500]}\n```"
        chunks.append(part)

    return "\n\n".join(chunks)


class BpmnGenerationHarness:
    """
    Harnais de génération BPMN avec RAG MongoDB, outils MCP/BPMN
    et boucle de correction tant que le schéma n'est pas conforme.
    """

    def __init__(
        self,
        llm_client: AsyncOpenAI,
        tool_executor: Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]],
        model: str = LLM_MODEL,
        max_iterations: int = MAX_ITERATIONS,
    ) -> None:
        self.llm_client = llm_client
        self.tool_executor = tool_executor
        self.model = model
        self.max_iterations = max_iterations

    async def _call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return await self.tool_executor(name, arguments)

    def _build_system_prompt(self, rag_context: str) -> str:
        base_prompt = (
            "Tu es un architecte BPMN 2.0 expert. Génère un XML BPMN 2.0 valide, "
            "cohérent et complet avec les namespaces officiels BPMN, BPMNDI, DC et DI.\n"
            "Workflow attendu :\n"
            "1. Produis le XML BPMN 2.0.\n"
            "2. Appelle `validate_bpmn_xml` pour vérifier le schéma.\n"
            "3. Si `validate_bpmn_xml` signale des erreurs, corrige le XML et revalide.\n"
            "4. Une fois valide, appelle `compute_bpmn_layout`, puis `finalize_bpmn_diagram`.\n"
            "5. Retourne enfin le XML BPMN final propre sans balises Markdown superflues."
        )
        if rag_context:
            return f"{base_prompt}\n\nContexte RAG (références BPMN issues de MongoDB) :\n{rag_context}"
        return base_prompt

    async def run(
        self,
        diagram_id: str,
        prompt: str,
        rag_context: str = "",
    ) -> HarnessResult:
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": self._build_system_prompt(rag_context)},
            {
                "role": "user",
                "content": f"Diagram ID: {diagram_id}\nDemande utilisateur:\n{prompt.strip()}",
            },
        ]

        latest_xml = ""
        latest_errors: list[str] = ["Aucune validation effectuée."]
        finalized = False

        for iteration in range(1, self.max_iterations + 1):
            response = await self.llm_client.chat.completions.create(
                model=self.model,
                messages=messages,
                tools=BPMN_TOOLS,
                tool_choice="auto",
                temperature=0.2,
            )

            choice = response.choices[0]
            assistant_msg = choice.message
            assistant_content = assistant_msg.content or ""
            tool_calls = assistant_msg.tool_calls or []

            assistant_entry: dict[str, Any] = {
                "role": "assistant",
                "content": assistant_content,
            }
            if tool_calls:
                assistant_entry["tool_calls"] = [
                    {
                        "id": tc.id,
                        "type": "function",
                        "function": {
                            "name": tc.function.name,
                            "arguments": tc.function.arguments,
                        },
                    }
                    for tc in tool_calls
                ]
            messages.append(assistant_entry)

            if "<" in assistant_content and "</" in assistant_content:
                latest_xml = extract_xml_payload(assistant_content)

            # Si le LLM invoque des outils BPMN / MCP
            if tool_calls:
                for tc in tool_calls:
                    fn_name = tc.function.name
                    try:
                        args = json.loads(tc.function.arguments or "{}")
                    except json.JSONDecodeError:
                        args = {}

                    if "xml_content" in args and isinstance(args["xml_content"], str):
                        args["xml_content"] = extract_xml_payload(args["xml_content"])
                        latest_xml = args["xml_content"]

                    tool_result = await self._call_tool(fn_name, args)

                    if fn_name == "validate_bpmn_xml":
                        is_valid = bool(tool_result.get("valid", False))
                        errs = list(tool_result.get("errors") or [])
                        if not is_valid and not errs:
                            errs = ["Schéma BPMN non conforme selon validate_bpmn_xml."]
                        latest_errors = errs

                    if fn_name == "compute_bpmn_layout" and tool_result.get("xml_content"):
                        latest_xml = extract_xml_payload(str(tool_result["xml_content"]))

                    if fn_name == "finalize_bpmn_diagram" and tool_result.get("ok"):
                        finalized = True
                        if tool_result.get("xml_content"):
                            latest_xml = extract_xml_payload(str(tool_result["xml_content"]))

                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.id,
                            "content": json.dumps(tool_result, ensure_ascii=False),
                        }
                    )

                # Si le diagramme a été validé et finalisé, on peut sortir dès que le modèle conclut
                if finalized and not latest_errors:
                    is_ok, local_errs = local_validate_bpmn_schema(latest_xml)
                    if is_ok:
                        return HarnessResult(
                            valid=True,
                            xml_content=latest_xml,
                            iterations=iteration,
                            validation_errors=[],
                            finalized=True,
                        )
                    latest_errors = local_errs
                continue

            # Sans appel d'outil : on vérifie directement le XML produit par le LLM
            candidate_xml = extract_xml_payload(assistant_content) or latest_xml
            latest_xml = candidate_xml
            is_ok, errs = local_validate_bpmn_schema(candidate_xml)

            if is_ok:
                # Exécution automatique des outils MCP si le modèle a produit un XML valide
                # sans avoir appelé explicitement les tools
                val_res = await self._call_tool("validate_bpmn_xml", {"xml_content": candidate_xml})
                if val_res.get("valid", False):
                    layout_res = await self._call_tool(
                        "compute_bpmn_layout", {"xml_content": candidate_xml}
                    )
                    layout_xml = extract_xml_payload(
                        str(layout_res.get("xml_content") or candidate_xml)
                    )
                    fin_res = await self._call_tool(
                        "finalize_bpmn_diagram",
                        {"diagram_id": diagram_id, "xml_content": layout_xml},
                    )
                    final_xml = extract_xml_payload(
                        str(fin_res.get("xml_content") or layout_xml)
                    )
                    return HarnessResult(
                        valid=True,
                        xml_content=final_xml,
                        iterations=iteration,
                        validation_errors=[],
                        finalized=bool(fin_res.get("ok", True)),
                    )
                errs = list(val_res.get("errors") or ["Validation MCP échouée."])

            latest_errors = errs
            messages.append(
                {
                    "role": "user",
                    "content": (
                        "Le schéma BPMN retourné n'est pas conforme. Corrige-le en tenant "
                        "compte des erreurs suivantes :\n- "
                        + "\n- ".join(latest_errors)
                        + "\nRenvoie un XML BPMN 2.0 complet et valide."
                    ),
                }
            )

        return HarnessResult(
            valid=False,
            xml_content=latest_xml,
            iterations=self.max_iterations,
            validation_errors=latest_errors,
            finalized=finalized,
        )