# PixelForge AI ONNX model notices

The following weights run locally through ONNX Runtime DirectML. PixelForge does
not send frames to an inference server.

- `2x_ModernSpanimationV1_fp32_op17.onnx` — ModernSpanimationV1 by TNTwise,
  MIT license, source: <https://github.com/TNTwise/Models/releases/tag/2x_ModernSpanimationV1>
- `4xSPANkendata_fp32.onnx` — SPANkendata by Crustaceous D / terrainer,
  CC-BY-SA-4.0, source: <https://github.com/terrainer/AI-Upscaling-Models/tree/main/4xSPANkendata>

Model licenses apply to their respective weight files. Runtime and application
licenses remain separate.

## Fidelity restore graphs (`restore/`)

`restore/restore-general-x4.onnx`, `restore/restore-natural-x4.onnx`,
`restore/restore-strong-x4.onnx` and `restore/restore-anime-x4.onnx` embed the
official Real-ESRGAN network weights (`realesr-general-x4v3`,
`realesr-general-wdn-x4v3`, `realesr-animevideov3`,
<https://github.com/xinntao/Real-ESRGAN/releases/tag/v0.2.5.0>) followed by
PixelForge's own fidelity head (source-anchored Y'CbCr detail fusion, Lanczos
anchor).  `restore/fidelity_head_nvidia_x*.onnx` contain only the PixelForge
head and no third-party weights.  The graphs are produced reproducibly by
`tools/build_restore_models.py`.

Real-ESRGAN is distributed under the BSD 3-Clause License:

```
BSD 3-Clause License

Copyright (c) 2021, Xintao Wang
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its
   contributors may be used to endorse or promote products derived from
   this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```
