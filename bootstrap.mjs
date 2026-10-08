import {readFile,mkdir,writeFile} from 'node:fs/promises';
import {dirname} from 'node:path';
const source=JSON.parse(await readFile(new URL('./source.json',import.meta.url),'utf8'));
for(const [path,content] of Object.entries(source)){await mkdir(dirname(path),{recursive:true});await writeFile(path,typeof content==='string'?content:Buffer.from(content.base64,'base64'));}
console.log('Application source prepared');
