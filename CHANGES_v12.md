# Relay v12
- New job type SAM_SELECT (smart selection for the Client): interactive like CROP_ERASE (served before stitches, selectable with ?only=SAM_SELECT). Prompt points travel in the job options, one small picture as the file, the mask comes back as result.jpg.
- Overview version 12; tests extended (`node test.js` passes). No other behaviour changed.
