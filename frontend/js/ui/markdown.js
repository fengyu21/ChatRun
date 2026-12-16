import MarkdownIt from "../../vendor/markdown-it-15.0.3/markdown-it.esm.min.mjs";

const markdown = new MarkdownIt({ html: false, breaks: true, linkify: true });
markdown.validateLink = (url) => /^https?:\/\//i.test(url);

// 图片只显示替代文字，消息本身不会发出图片请求。
markdown.renderer.rules.image = (tokens, index, options, env, renderer) =>
  markdown.utils.escapeHtml(renderer.renderInlineAsText(tokens[index].children, options, env));
markdown.renderer.rules.table_open = () => '<div class="markdown-table"><table>\n';
markdown.renderer.rules.table_close = () => "</table></div>\n";

export function renderMarkdown(text) {
  return markdown.render(text);
}
