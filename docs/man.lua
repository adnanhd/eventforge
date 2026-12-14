-- The man writer's option and definition lists set compactly, as the hand-made pages were: no blank line between
-- entries (.PD 0), and a .TP indent that keeps each tag on the line of its text when the widest tag of the list fits
-- in WIDEST ens. Other writers leave the lists as they are.
if FORMAT ~= "man" then
  return {}
end

local WIDEST = 24 -- the widest indent, in ens; a list with a wider tag keeps the default indent
-- the page's line width and wrapping, without its template
local TEXT = { columns = PANDOC_WRITER_OPTIONS.columns, wrap_text = PANDOC_WRITER_OPTIONS.wrap_text }
local TAG = { columns = PANDOC_WRITER_OPTIONS.columns, wrap_text = "wrap-none" }

-- BLOCKS as the man writer writes them with OPTIONS, without the newlines at the end.
local function man(blocks, options)
  return (pandoc.write(pandoc.Pandoc(blocks), "man", options):gsub("\n+$", ""))
end

function DefinitionList(list)
  local widest = 0
  for _, item in ipairs(list.content) do
    widest = math.max(widest, utf8.len(pandoc.utils.stringify(item[1])))
  end
  local tp = widest + 2 <= WIDEST and (".TP " .. (widest + 2) .. "n") or ".TP"
  local out = { ".PD 0" }
  for _, item in ipairs(list.content) do
    local term = item[1]:walk({ Code = function(code) return pandoc.Strong(code) end })
    table.insert(out, tp)
    table.insert(out, man({ pandoc.Plain(term) }, TAG))
    for _, blocks in ipairs(item[2]) do
      local first, rest = blocks[1], { table.unpack(blocks, 2) }
      if first then
        table.insert(out, man({ first.t == "Para" and pandoc.Plain(first.content) or first }, TEXT))
      end
      if #rest > 0 then
        table.insert(out, ".RS")
        table.insert(out, man(rest, TEXT))
        table.insert(out, ".RE")
      end
    end
  end
  table.insert(out, ".PD")
  return pandoc.RawBlock("man", table.concat(out, "\n"))
end
