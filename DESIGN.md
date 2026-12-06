# RailGuard design

The dashboard is read by a depot maintenance engineer. Its one job: show at a glance whether the
train's air compressor is healthy, and if not, why. Every choice below serves that job.

## 1. Theme and atmosphere
A railway signal box. Status is shown the way rail staff already read it: as a signal aspect
(red, amber, green lamp). The signal panel is the only dark, bold element on the page; everything
else is quiet, light and ruled, like a printed maintenance sheet.

## 2. Colour and roles
| Name | Hex | Role |
|---|---|---|
| Porcelain | `#F3F5F6` | Page background |
| Slate | `#17262E` | Text, signal housing, pipeline line |
| Slate 60 | `#5B6B74` | Secondary text, axis labels, threshold lines |
| Rule | `#D5DCE0` | Section rules, gridlines |
| Data blue / orange / aqua | `#257de0` / `#f47230` / `#00b894` | Chart series, always in this order |
| Signal green / amber / red | `#0aac23` / `#fbb315` / `#dc3c3d` | Status only, never a data series, always with a text label |

Light theme only (`.streamlit/config.toml` forces it), so the signal colours read the same for every viewer.

## 3. Typography
Barlow, a typeface modelled on road and rail signage. Barlow Semi Condensed (600–700) for the name,
status and figures; Barlow (400–600) for text. Figures use tabular numerals so live numbers don't jitter.
Sentence case everywhere. No all-caps labels, no monospace.

## 4. Components
- **Signal panel**: three hooded lamps; the lit one matches the status. Beside it: the status as a
  headline, one plain sentence explaining it, then five figures. Figures past an alert level turn light red.
- **Sections**: a 1px rule, a title and one line saying what the chart shows. No cards or shadows.
- **Charts**: Plotly, transparent background, hairline grid, no toolbar, alert levels as dotted lines
  with their value written on them.
- **Event log**: a list, newest first; a dot in the status colour plus the alert name in words.
- **Pipeline**: drawn as a metro line, one stop per component, with live counts.

## 5. Layout
Max width 1320px, left aligned. Order follows the question an engineer asks: status, then the derived
duty cycle (full width), then the evidence (pressure, oil), then history (duty mix, event log), then
how the data got here. Columns stack on phones.

## 6. Depth
Flat. The signal panel is the only filled surface. Separation comes from rules and spacing.

## 7. Do and don't
- Do write copy as plain statements of what is happening ("Air leak suspected").
- Do keep thresholds identical to `consumers/health_monitor.py`.
- Don't use emoji, gradients, glow or hover effects for decoration. The only motion is the red lamp
  pulsing during an air leak and the live dot, both off under reduced motion.
- Don't show a status by colour alone.

## 8. Responsive
Streamlit columns stack below ~640px; the pipeline line turns vertical below 760px.
