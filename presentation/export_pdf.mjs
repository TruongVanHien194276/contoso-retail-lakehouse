// Xuất từ PPTX cuối, dùng font có sẵn trên máy
import fs from 'node:fs/promises';
import { FileBlob, PresentationFile, registerPdfFontFace } from '@oai/artifact-tool';

const [source, target] = process.argv.slice(2);
if (!source || !target) throw new Error('Cần đường dẫn PPTX và PDF');

const fontDir = process.env.DECK_FONT_DIR ?? '/System/Library/Fonts/Supplemental';
for (const [file, weight, style] of [
  ['Arial.ttf', 400, 'normal'],
  ['Arial Bold.ttf', 700, 'normal'],
  ['Arial Italic.ttf', 400, 'italic'],
  ['Arial Bold Italic.ttf', 700, 'italic'],
]) {
  registerPdfFontFace({
    family: 'Arial', weight, style,
    source: new Uint8Array(await fs.readFile(`${fontDir}/${file}`)),
  });
}

const presentation = await PresentationFile.importPptx(await FileBlob.load(source));
const pdf = await presentation.export({ format: 'pdf' });
await fs.writeFile(target, new Uint8Array(await pdf.arrayBuffer()));
console.log(target);
