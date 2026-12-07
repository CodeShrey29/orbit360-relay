# Relay v12 (unchanged server) + test_v30_lanes.js
`node test_v30_lanes.js`: a stitch is leased and stays running; a SAM_SELECT and a CROP_ERASE are answered by the edit lane at once; lanes never take each other's jobs; long-poll wakes the edit lane; both lanes appear in the workers list.
