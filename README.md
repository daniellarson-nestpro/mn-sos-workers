# mn-sos-workers

GitHub Actions workers that fetch public Minnesota Secretary of State business detail pages
(mblsportal.sos.mn.gov), one shard of filing GUIDs per job, paced at one request every 2 seconds per worker.
Results are uploaded as 1-day artifacts and merged elsewhere.
