const { layoutProcess } = require('bpmn-auto-layout');

let inputXml = '';

process.stdin.setEncoding('utf8');

process.stdin.on('data', (chunk) => {
  inputXml += chunk;
});

process.stdin.on('end', async () => {
  try {
    if (!inputXml.trim()) {
      console.error('Erreur: XML BPMN vide reçu sur stdin.');
      process.exit(1);
    }
    const diagramWithLayout = await layoutProcess(inputXml);
    process.stdout.write(diagramWithLayout);
  } catch (err) {
    console.error('Erreur lors du calcul auto-layout:', err.message || err);
    process.exit(1);
  }
});