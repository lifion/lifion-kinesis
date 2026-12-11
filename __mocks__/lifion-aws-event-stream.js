import { Transform } from 'node:stream';

function Parser() {
  const parser = new Transform({
    objectMode: true,
    transform(chunk, encoding, callback) {
      parser.push(chunk);
      callback();
    }
  });
  return parser;
}

export { Parser };
export default { Parser };
