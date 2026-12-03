import React, { useEffect, useRef, useState } from 'react';
import BpmnModeler from 'bpmn-js/lib/Modeler';

const API_BASE = import.meta.env.VITE_API_BASE_URL || "http://localhost:8000";

export default function App() {
  const containerRef = useRef(null);
  const modelerRef = useRef(null);
  //pour pouvoir fermer proprement un éventuel flux SSE précédent si l'utilisateur relance une génération
  const eventSourceRef = useRef(null);

  const [prompt, setPrompt] = useState(
    "Lorsqu'un client soumet une demande de crédit en ligne, le système vérifie automatiquement son score. Si le score est suffisant, un conseiller valide le dossier et édite l'offre de prêt. Sinon, un refus motivé est envoyé automatiquement."
  );
  const [currentXml, setCurrentXml] = useState(null);
  const [iterateMode, setIterateMode] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  // AJOUT Herve - Etats pour l'alimentation de la base de connaissances (pgvector)
  const [showKnowledgeModal, setShowKnowledgeModal] = useState(false);
  const [knowledgeTitle, setKnowledgeTitle] = useState('');
  const [knowledgeContent, setKnowledgeContent] = useState('');
  const [knowledgeLoading, setKnowledgeLoading] = useState(false);
  const [knowledgeFeedback, setKnowledgeFeedback] = useState({ type: '', text: '' })
  // FIN Ajout Herve

  // Initialisation du canvas bpmn-js
  useEffect(() => {
    const modeler = new BpmnModeler({
      container: containerRef.current,
    });
    modelerRef.current = modeler;
    // Ajout HERVE Initialiser un diagramme vierge au démarrage
    modeler.createDiagram().then(() => {
    modeler.get('canvas').zoom('fit-viewport');
    }).catch((err) => {
      console.error('Erreur initialisation diagramme vierge :', err);
    });
    // End Herve
    return () => modeler.destroy();
  }, []);

  // Chargement du XML dans bpmn-js dès qu'il est généré
  const renderDiagram = async (xml) => {
    try {
      await modelerRef.current.importXML(xml);
      const canvas = modelerRef.current.get('canvas');
      canvas.zoom('fit-viewport');
      setCurrentXml(xml);
    } catch (err) {
      setError("Erreur d'affichage dans bpmn-js : " + err.message);
    }
  };
  const handleGenerate = async (e) => {
    e.preventDefault();
    if (!prompt.trim()) return;

    // Fermer une éventuelle connexion SSE encore ouverte
    if (eventSourceRef.current) {
      eventSourceRef.current.close();
      eventSourceRef.current = null;
    }

    setLoading(true);
    setError('');

    try {
      // 1. Conservation de ta logique d'itération manuelle sur le canvas
      let xmlToSend = null;
      if (iterateMode && modelerRef.current && currentXml) {
        const { xml } = await modelerRef.current.saveXML({ format: true });
        xmlToSend = xml;
      }

      // 2. Déclenchement asynchrone sur l'API Gateway (retourne immédiatement un process_id)
      const response = await fetch(`${API_BASE}/api/v2/processes`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          prompt,
          current_xml: xmlToSend,
        }),
      });

      const initData = await response.json();
      if (!response.ok) {
        throw new Error(initData.detail || 'Erreur lors de l\'initialisation du processus');
      }

      const { process_id } = initData;

      // 3. Ouverture du flux temps réel (Server-Sent Events) lié aux Change Streams Atlas
      const es = new EventSource(`${API_BASE}/api/v2/processes/${process_id}/stream`);
      eventSourceRef.current = es;

      let diagramRendered = false;

      es.onmessage = async (event) => {
        try {
          const data = JSON.parse(event.data);

          // Étape A : Dès que svc-bpmn-architect publie le XML, on l'affiche immédiatement
          if (data.bpmn_xml && !diagramRendered) {
            diagramRendered = true;
            await renderDiagram(data.bpmn_xml);
            // On peut déjà libérer le spinner principal dès que le diagramme est visible
            setLoading(false);
          }

          // Étape B : Quelques secondes plus tard, svc-gherkin-jira pousse les User Stories
          if (data.user_stories && data.user_stories.length > 0) {
            // Adapte le nom du setter selon ton state existant (ex: setUserStories ou setStories)
            setUserStories(data.user_stories);
          }

          // Étape C : Fin du pipeline ou gestion d'erreur serveur
          if (data.status === 'COMPLETED') {
            setLoading(false);
            es.close();
            eventSourceRef.current = null;
          } else if (data.status === 'FAILED') {
            setError(data.error || 'Erreur lors du traitement asynchrone');
            setLoading(false);
            es.close();
            eventSourceRef.current = null;
          }
        } catch (parseErr) {
          console.error('Erreur de parsing SSE:', parseErr);
        }
      };

      es.onerror = () => {
        // Ne déclenche une erreur UI que si le diagramme n'a pas encore été reçu
        if (!diagramRendered) {
          setError('Connexion temps réel interrompue avec le serveur.');
        }
        setLoading(false);
        es.close();
        eventSourceRef.current = null;
      };

    } catch (err) {
      setError(err.message);
      setLoading(false);
    }
  };
  
  /*const handleGenerate = async (e) => {
    e.preventDefault();
    if (!prompt.trim()) return;

    setLoading(true);
    setError('');

    try {
      // Si mode itération actif, on récupère l'éventuelle retouche manuelle faite sur le canvas
      let xmlToSend = null;
      if (iterateMode && modelerRef.current && currentXml) {
        const { xml } = await modelerRef.current.saveXML({ format: true });
        xmlToSend = xml;
      }

      const response = await fetch(`${API_BASE}/api/v1/generate-bpmn`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          prompt,
          current_xml: xmlToSend,
        }),
      });

      const data = await response.json();
      if (!response.ok) {
        throw new Error(data.detail || 'Erreur lors de la génération BPMN');
      }

      await renderDiagram(data.bpmn_xml);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  };*/

  const downloadFile = (content, filename, mimeType) => {
    const blob = new Blob([content], { type: mimeType });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = filename;
    link.click();
    URL.revokeObjectURL(url);
  };

  const handleExportBpmn = async () => {
    if (!modelerRef.current) return;
    const { xml } = await modelerRef.current.saveXML({ format: true });
    downloadFile(xml, 'processus.bpmn', 'application/xml');
  };

  const handleExportSvg = async () => {
    if (!modelerRef.current) return;
    const { svg } = await modelerRef.current.saveSVG();
    downloadFile(svg, 'processus.svg', 'image/svg+xml');
  };

  // AJout 
  const handleFileUpload = (e) => {
    const file = e.target.files?.[0];
    if (!file) return;
    if (!knowledgeTitle.trim()) {
      setKnowledgeTitle(file.name.replace(/\.[^/.]+$/, ''));
    }
    const reader = new FileReader();
    reader.onload = (event) => {
      setKnowledgeContent(event.target?.result || '');
    };
    reader.readAsText(file);
  };

  const handleSaveKnowledge = async (e) => {
    e.preventDefault();
    if (!knowledgeTitle.trim() || !knowledgeContent.trim()) return;

    setKnowledgeLoading(true);
    setKnowledgeFeedback({ type: '', text: '' });

    try {
      const response = await fetch(`${API_BASE}/api/v1/knowledge`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          title: knowledgeTitle.trim(),
          content: knowledgeContent.trim(),
        }),
      });

      const data = await response.json();
      if (!response.ok) {
        throw new Error(data.detail || "Erreur lors de l'indexation dans pgvector");
      }

      setKnowledgeFeedback({
        type: 'success',
        text: 'Règle métier vectorisée et enregistrée dans pgvector.',
      });
      setKnowledgeTitle('');
      setKnowledgeContent('');
    } catch (err) {
      setKnowledgeFeedback({ type: 'error', text: err.message });
    } finally {
      setKnowledgeLoading(false);
    }
  };

  // AJOUT HERVE - Export vers Jira via n8n
  const handleExportToJira = async () => {
    console.log("CLIC JIRA OK — currentXml length:", currentXml?.length);
    if (!currentXml) {
      alert("currentXml est vide au moment du clic");
      return;
    }

    setLoading(true);
    setError('');
    try {
      const response = await fetch("http://localhost:8000/api/v1/integrations/jira/extract-stories", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          process_name: (prompt || "Processus Métier BPMN").slice(0, 80),
          bpmn_xml: currentXml,
          jira_project_key: "BPMN",
          push_to_n8n: true, // Passez à true dès que le webhook n8n est actif
        }),
      });

      const data = await response.json();

      if (!response.ok) {
        throw new Error(data.detail || `Erreur HTTP ${response.status}`);
      }

      alert(
        `${data.stories_count} User Stories Gherkin générées` +
        (data.n8n_dispatched ? " et envoyées à Jira via n8n." : " (prêtes pour n8n).")
      );
    } catch (err) {
      console.error("Erreur sync Jira :", err);
      setError(`Erreur sync Jira : ${err.message}`);
    } finally {
      setLoading(false);
    }
  };
  // FIN AJOUT HERVE

  return (
    <div style={{ display: 'flex', height: '100vh', width: '100vw', overflow: 'hidden' }}>
      {/* Panneau latéral gauche : Prompt & Contrôles */}
      <aside
        style={{
          width: '380px',
          backgroundColor: '#f8fafc',
          borderRight: '1px solid #e2e8f0',
          padding: '20px',
          display: 'flex',
          flexDirection: 'column',
          gap: '16px',
        }}
      >
        <div>
          <h2 style={{ margin: '0 0 4px 0', fontSize: '1.25rem', color: '#0f172a' }}>
            BPMN Architect AI
          </h2>
          <p style={{ margin: 0, fontSize: '0.85rem', color: '#64748b' }}>
            Génération BPMN 2.0 validée XSD via MCP
          </p>
        </div>

        <form onSubmit={handleGenerate} style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>
          <label style={{ fontSize: '0.9rem', fontWeight: 600, color: '#334155' }}>
            Description du processus métier :
          </label>
          <textarea
            rows={8}
            value={prompt}
            onChange={(e) => setPrompt(e.target.value)}
            placeholder="Décrivez les acteurs, les étapes, les conditions et les événements de fin..."
            style={{
              width: '100%',
              boxSizing: 'border-box',
              padding: '10px',
              borderRadius: '6px',
              border: '1px solid #cbd5e1',
              fontSize: '0.9rem',
              resize: 'vertical',
            }}
          />

          {currentXml && (
            <label style={{ display: 'flex', alignItems: 'center', gap: '8px', fontSize: '0.85rem', color: '#334155' }}>
              <input
                type="checkbox"
                checked={iterateMode}
                onChange={(e) => setIterateMode(e.target.checked)}
              />
              Modifier le diagramme actuel (itération)
            </label>
          )}

          <button
            type="submit"
            disabled={loading}
            style={{
              padding: '10px 16px',
              backgroundColor: loading ? '#94a3b8' : '#2563eb',
              color: '#ffffff',
              border: 'none',
              borderRadius: '6px',
              fontWeight: 600,
              cursor: loading ? 'not-allowed' : 'pointer',
            }}
          >
            {loading ? 'Génération & validation XSD...' : 'Générer le BPMN'}
          </button>
        </form>

        {error && (
          <div
            style={{
              padding: '10px',
              backgroundColor: '#fee2e2',
              color: '#991b1b',
              borderRadius: '6px',
              fontSize: '0.85rem',
            }}
          >
            {error}
          </div>
        )}
        {currentXml && (
          <div style={{ marginTop: 'auto', display: 'flex', flexDirection: 'column', gap: '8px' }}>
            <div style={{ display: 'flex', gap: '8px' }}>
              <button
                type="button"
                onClick={handleExportBpmn}
                style={{
                  flex: 1,
                  padding: '8px',
                  backgroundColor: '#ffffff',
                  border: '1px solid #cbd5e1',
                  borderRadius: '6px',
                  cursor: 'pointer',
                  fontSize: '0.85rem',
                }}
              >
                Exporter .BPMN
              </button>
              <button
                type="button"
                onClick={handleExportSvg}
                style={{
                  flex: 1,
                  padding: '8px',
                  backgroundColor: '#ffffff',
                  border: '1px solid #cbd5e1',
                  borderRadius: '6px',
                  cursor: 'pointer',
                  fontSize: '0.85rem',
                }}
              >
                Exporter .SVG
              </button>
              <button
                type="button"
                onClick={handleExportToJira}
                disabled={!currentXml || loading}
                style={{
                  flex: 1,
                  padding: '8px',
                  borderRadius: '6px',
                  border: '1px solid #0284c7',
                  backgroundColor: '#e0f2fe',
                  color: '#0369a1',
                  fontWeight: '600',
                  fontSize: '0.85rem',
                  cursor: !currentXml || loading ? 'not-allowed' : 'pointer',
                  opacity: !currentXml || loading ? 0.5 : 1,
                }}
              >
                Vers JIRA
              </button>
            </div>
          </div>
        )}

        <button
          type="button"
          onClick={() => {
            setKnowledgeFeedback({ type: '', text: '' });
            setShowKnowledgeModal(true);
          }}
          style={{
            marginTop: currentXml ? '0' : 'auto',
            padding: '10px 14px',
            backgroundColor: '#0f766e',
            color: '#ffffff',
            border: 'none',
            borderRadius: '6px',
            fontWeight: '600',
            cursor: 'pointer',
          }}
        >
          + Ajouter une règle métier (RAG)
        </button>
      </aside>

      {/* Zone centrale droite : Canvas interactif bpmn-js */}
      <main style={{ flex: 1, position: 'relative', backgroundColor: '#ffffff' }}>
        <div ref={containerRef} style={{ width: '100%', height: '100%' }} />
        {!currentXml && !loading && (
          <div
            style={{
              position: 'absolute',
              top: '50%',
              left: '50%',
              transform: 'translate(-50%, -50%)',
              color: '#94a3b8',
              pointerEvents: 'none',
              textAlign: 'center',
            }}
          >
            Saisissez un besoin métier à gauche pour afficher le diagramme BPMN 2.0
          </div>
        )}
      </main>

      {/* Ajout herve - Modale d'alimentation de la base de connaissances pgvector */}
      {showKnowledgeModal && (
        <div
          style={{
            position: 'fixed',
            inset: 0,
            backgroundColor: 'rgba(15, 23, 42, 0.55)',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            zIndex: 1000,
          }}
        >
          <div
            style={{
              backgroundColor: '#ffffff',
              borderRadius: '10px',
              padding: '24px',
              width: '540px',
              maxWidth: '92vw',
              boxShadow: '0 20px 25px -5px rgba(0, 0, 0, 0.2)',
            }}
          >
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '16px' }}>
              <h2 style={{ margin: 0, fontSize: '18px', color: '#0f172a' }}>
                Alimenter la base de connaissances (pgvector)
              </h2>
              <button
                type="button"
                onClick={() => setShowKnowledgeModal(false)}
                style={{ background: 'none', border: 'none', fontSize: '20px', cursor: 'pointer', color: '#64748b' }}
              >
                ×
              </button>
            </div>
            <form onSubmit={handleSaveKnowledge} style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>
              <div>
                <label style={{ display: 'block', fontSize: '13px', fontWeight: '600', marginBottom: '4px', color: '#334155' }}>
                  Importer un fichier texte (.txt, .md, .bpmn) — optionnel
                </label>
                <input type="file" accept=".txt,.md,.xml,.bpmn,.json" onChange={handleFileUpload} />
              </div>

              <div>
                <label style={{ display: 'block', fontSize: '13px', fontWeight: '600', marginBottom: '4px', color: '#334155' }}>
                  Titre de la règle ou du référentiel
                </label>
                <input
                  type="text"
                  required
                  placeholder="Ex : Règles d'octroi crédit immobilier / Convention BPMN interne"
                  value={knowledgeTitle}
                  onChange={(e) => setKnowledgeTitle(e.target.value)}
                  style={{
                    width: '100%',
                    padding: '8px 10px',
                    borderRadius: '6px',
                    border: '1px solid #cbd5e1',
                    boxSizing: 'border-box',
                  }}
                />
              </div>

              <div>
                <label style={{ display: 'block', fontSize: '13px', fontWeight: '600', marginBottom: '4px', color: '#334155' }}>
                  Contenu (règles métier, acteurs, seuils, étapes obligatoires)
                </label>
                <textarea
                  required
                  rows={8}
                  placeholder="Saisissez ou collez le texte qui sera vectorisé avec text-embedding-004 dans PostgreSQL..."
                  value={knowledgeContent}
                  onChange={(e) => setKnowledgeContent(e.target.value)}
                  style={{
                    width: '100%',
                    padding: '8px 10px',
                    borderRadius: '6px',
                    border: '1px solid #cbd5e1',
                    fontFamily: 'inherit',
                    boxSizing: 'border-box',
                  }}
                />
              </div>

              {knowledgeFeedback.text && (
                <div
                  style={{
                    padding: '10px',
                    borderRadius: '6px',
                    fontSize: '13px',
                    backgroundColor: knowledgeFeedback.type === 'success' ? '#dcfce7' : '#fee2e2',
                    color: knowledgeFeedback.type === 'success' ? '#166534' : '#991b1b',
                  }}
                >
                  {knowledgeFeedback.text}
                </div>
              )}

              <div style={{ display: 'flex', justifyContent: 'flex-end', gap: '10px', marginTop: '8px' }}>
                <button
                  type="button"
                  onClick={() => setShowKnowledgeModal(false)}
                  style={{
                    padding: '8px 14px',
                    borderRadius: '6px',
                    border: '1px solid #cbd5e1',
                    backgroundColor: '#f8fafc',
                    cursor: 'pointer',
                  }}
                >
                  Fermer
                </button>
                <button
                  type="submit"
                  disabled={knowledgeLoading}
                  style={{
                    padding: '8px 16px',
                    borderRadius: '6px',
                    border: 'none',
                    backgroundColor: '#0f766e',
                    color: '#ffffff',
                    fontWeight: '600',
                    cursor: knowledgeLoading ? 'not-allowed' : 'pointer',
                  }}
                >
                  {knowledgeLoading ? 'Vectorisation...' : 'Enregistrer dans pgvector'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

    </div>
  );
}