function make_imaging_golden(jobFile)
% MAKE_IMAGING_GOLDEN  Run the production MATLAB imaging<->behavior sync on test inputs and save its output.
%
%   make_imaging_golden(jobFile)
%
%   jobFile is JSON:
%     matlab_repo : a U19-pipeline-matlab checkout (with PR #72, trialFullyImaged)
%     extra_path  : folders to add to the path (the ViRMEn classes, so real logs load)
%     sessions    : [{name, tiffs: [paths in file_number order], log: behavior .mat, out: .mat to write}]
%     functions   : {in, out}, optional: trialFullyImaged on hand-built vectors
%
%   For each session it runs, as SyncImagingBehavior.makeTuples does, getSyncInfo on every TIFF and the
%   label/span code, and saves the eight SyncImagingBehavior fields, the raw getSyncInfo output per file,
%   the warnings printed and any error. The code is read from SyncImagingBehavior.m and run with eval,
%   with only the database lookups left out (the TIFF list and the behavior log are given instead), like
%   tests/TestPartialTrialLabels.m and tests/TestSyncImagingFileOrder.m in U19-pipeline-matlab.
%
%   build_goldens.py writes the job, runs this through MATLAB and converts the output to .npz fixtures.

  job  = jsondecode(fileread(jobFile));
  repo = job.matlab_repo;
  addpath(fullfile(repo, 'utils', 'imagingSync'));
  addpath(fullfile(repo, 'utils', 'psychometric_utils', 'binarySearch'));
  if isfield(job, 'extra_path') && ~isempty(job.extra_path)
    for p = cellstr(job.extra_path)'
      addpath(p{:});
    end
  end

  source   = splitlines(fileread(fullfile(repo, 'schemas', '+imaging_pipeline', 'SyncImagingBehavior.m')));
  body     = syncBody(source);
  helpers  = tempname;
  mkdir(helpers);
  cleanup  = onCleanup(@() cellfun(@(f) f(), {@() rmpath(helpers), @() rmdir(helpers, 's')}));
  writeLocalFunction(source, 'function block = fixLogs(block)', helpers, 'fixLogs');
  writeLocalFunction(source, 'function empty_key = create_empty_sync_key(key)', helpers, 'create_empty_sync_key');
  addpath(helpers);

  sessions = job.sessions;
  if iscell(sessions); sessions = [sessions{:}]; end
  for s = sessions(:)'
    fprintf('== %s (%d files)\n', s.name, numel(cellstr(s.tiffs)));
    out = runSession(body, cellstr(s.tiffs), s.log);
    save(s.out, '-struct', 'out', '-v7');
  end

  if isfield(job, 'functions')
    in      = load(job.functions.in);
    imaged  = false(1, numel(in.cases));
    for k = 1:numel(in.cases)
      c         = in.cases{k};
      imaged(k) = trialFullyImaged(c.iterTime, c.frames, c.frameTime, c.syncTime, c.syncIter, c.frameAcq, ...
                                   c.framePeriod);
    end
    save(job.functions.out, 'imaged', '-v7');
  end
end


function body = syncBody(lines)
% makeTuples from the sync config to the insert, without the lines that find the files in the database.
  first  = find(contains(lines, 'cfg.minBehaviorSecs'), 1);
  skip   = find(contains(lines, 'fov_bucket_directory'), 1);
  resume = find(contains(lines, 'struct(''movieFile'''), 1);
  last   = find(strcmp(strtrim(lines), 'self.insert(key);'), 1);
  assert(~isempty(first) && first < skip && skip < resume && resume < last, ...
         'SyncImagingBehavior.m no longer has the expected layout.');
  body   = strjoin([lines(first:skip-2); lines(resume:last-1)], newline);
end


function writeLocalFunction(lines, header, folder, name)
  first = find(strcmp(strtrim(lines), header), 1);
  assert(~isempty(first), 'No %s in SyncImagingBehavior.m.', name);
  last  = first + find(strcmp(lines(first+1:end), 'end'), 1);
  fid   = fopen(fullfile(folder, [name '.m']), 'w');
  fprintf(fid, '%s\n', lines{first:last});
  fclose(fid);
end


function out = runSession(body, movieFiles, logFile)
  fields = {'sync_im_frame', 'sync_im_frame_global', 'sync_behav_block_by_im_frame', ...
            'sync_behav_trial_by_im_frame', 'sync_behav_iter_by_im_frame', ...
            'sync_im_frame_span_by_behav_block', 'sync_im_frame_span_by_behav_trial', ...
            'sync_im_frame_span_by_behav_iter'};
  out = struct();
  [~, names, ext] = cellfun(@fileparts, movieFiles, 'UniformOutput', false);
  out.tiffs = strcat(names, ext);

  % getSyncInfo as makeTuples calls it, per file
  out.gsi_acquisition = zeros(1, numel(movieFiles));
  out.gsi_epoch       = zeros(numel(movieFiles), 6);
  out.gsi_nframes     = zeros(1, numel(movieFiles));
  out.gsi_frame_time  = [];
  out.gsi_sync_time   = [];
  out.gsi_data        = zeros(3, 0);
  for i = 1:numel(movieFiles)
    [acq, epoch, frameTime, syncTime, data] = getSyncInfo(movieFiles{i}, 'uint16', []);
    if isempty(data); data = zeros(3, numel(frameTime)); end
    out.gsi_acquisition(i) = acq;
    out.gsi_epoch(i, :)    = epoch;
    out.gsi_nframes(i)     = numel(frameTime);
    out.gsi_frame_time     = [out.gsi_frame_time, frameTime];
    out.gsi_sync_time      = [out.gsi_sync_time, syncTime];
    out.gsi_data           = [out.gsi_data, double(data(1:3, :))];
  end

  behavdata = load(logFile, 'log');
  [key, text, err] = runSync(body, movieFiles(:), behavdata.log.block);
  % -batch prints a warning as [<BS>Warning: ...]<BS>, wrapped at the console width
  text = strrep(text, char(8), '');
  out.warnings = regexp(text, '\[Warning: (.*?)\]\s*(?:\n|$)', 'tokens');
  out.warnings = regexprep(cellfun(@(t) t{1}, out.warnings, 'UniformOutput', false), '\s+', ' ');
  if isempty(out.warnings); out.warnings = {}; end
  if isempty(err)
    out.error_identifier = '';
    out.error_message    = '';
    for f = fields
      out.(f{:}) = key.(f{:});
    end
  else
    fprintf('   error: %s\n', err.message);
    out.error_identifier = err.identifier;
    out.error_message    = err.message;
  end
end


function [key, text, err] = runSync(body, movieFiles, block)
% The workspace makeTuples would have when it reaches the sync code.
  key           = struct(); %#ok<NASGU>
  self          = struct('insert', @(k) []); %#ok<NASGU>  only the empty-sync branch inserts
  fov_directory = 'golden'; %#ok<NASGU>
  block         = fixLogs(block); %#ok<NASGU>
  err           = [];
  text          = '';
  warning('off', 'backtrace');
  try
    text = evalc(body);
  catch e
    err  = e;
  end
end

