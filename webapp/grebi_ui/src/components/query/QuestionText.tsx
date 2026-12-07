import InputBadge from "./InputBadge";
import OutputBadge from "./OutputBadge";

/**
 * A template's question as a sentence, its `[words]{column}` as the words with
 * the column's badge and its `{parameter}` as the parameter's badge.
 */
export default function QuestionText({ question }: { question: string | undefined }) {
  return (
    <p className="text-lg text-neutral-dark mt-6 mb-6">
      {(question || "").split(/(\[[^\]]+\]\{[^}]+\}|\{[^}]+\})/).map((part, i) => {
        let mRef = part.match(/^\[([^\]]+)\]\{(.+)\}$/);
        if (mRef) {
          return <span key={i}><strong>{mRef[1]}</strong> (<OutputBadge>{mRef[2]}</OutputBadge>)</span>;
        }
        let mParam = part.match(/^\{(.+)\}$/);
        if (mParam) {
          return <InputBadge key={i}>{mParam[1]}</InputBadge>;
        }
        return part;
      })}
    </p>
  );
}
