# Automated Extraction of Comprehensive Digital Twins

This repository provides the code for **automated extraction of Comprehensive Digital Twin (CDT) models** from manufacturing data. The methodology combines Process Mining (PM) and Multi-Flow Process Mining (MFPM) with data analysis to construct **Multidimensional Stochastic Petri Nets (MDSPNs)** from **Multidimensional Event Logs (MELs)**.

The extracted models represent manufacturing process flow together with the effects of activities and resource states across relevant system dimensions, such as time, energy consumption, and waste generation. They can be used as executable simulation models for manufacturing analysis and what-if studies.

## Workflow

The extraction workflow starts from **validated MELs** and consists of the following steps.

1. **Process-flow discovery.** Discover process traces and their control-flow relations from a system-level MEL.
2. **Process-flow feature extraction.** Construct the Stochastic Petri Net (SPN) skeleton, including places, transitions, arcs, control-flow patterns, resource connections, and relevant execution features.
3. **Asset-behavior integration.** Use asset-specific MELs to represent resource availability and observed operating-state behavior within the process model.
4. **Multidimensional feature extraction.** Develop the Multidimensional Transition Table (MTT), which describes the contribution of each transition to the modeled dimensions and the associated impact type and value.
5. **MDSPN construction.** Combine the extracted SPN skeleton and MTT into a single multidimensional model.
6. **Simulation-ready representation.** Where supported by the provided implementation, encode the extracted model in Multidimensional Petri Net Markup Language (MDPNML) for execution with [MDPySPN](https://github.com/atikh/MDPySPN).

The specific modeled dimensions depend on the information available in the MELs. **Data preparation and validation are prerequisites for reliable extraction**; the code should not be assumed to correct every raw-data inconsistency automatically.

## Example Data

To make the methodology accessible for testing, we provide the **Multidimensional Event Logs used in our previous study** on automated CDT extraction. The study illustrates the methodology using a manufacturing process with time, energy-consumption, and waste-generation dimensions.

The example MELs allow interested users to explore the extraction workflow and generate multidimensional simulation models without collecting new manufacturing data.

**Reference**

Khodadadi, A., Lazarova-Molnar, S., & Li, X. (2026). Simulation-based multi-objective decision support for Comprehensive Digital Twins of smart manufacturing systems. Journal of Manufacturing Systems, 89, 483-503.

**Data scope:** The example MELs are associated with the previous illustrative case study. They should not be confused with the pharmaceutical production data discussed in subsequent research.

## Input Data

The extraction procedure requires a **system-level MEL** describing manufacturing activities. **Asset-specific MELs** provide additional information about the behavior of individual resources when this behavior is modeled.

Typical attributes include the following.

| Attribute | Description |
| --- | --- |
| `Time_Stamp` | Timestamp of the recorded event |
| `ID` / case identifier | Identifies a process instance or, for an asset log, a state interval |
| `Event` | Recorded activity or state event, including Begin and End where applicable |
| `Asset` | Resource associated with the event |
| Dimension-specific stamps | Recorded measurements, such as energy or waste values |
| Dimension type or source | Identifies the measurement category or source when needed |

The available MEL attributes determine which dimensions and transition impacts can be extracted. Consistent event names, case identifiers, timestamps, and asset names are essential. Duration-based activities should have sufficient information to determine their execution intervals.

## Getting Started

1. Download or clone the repository.
2. Install the Python dependencies specified by the repository.
3. Select the provided example MELs as the extraction inputs.
4. Configure the input and output paths in the extraction scripts.
5. Run the extraction entry point and inspect the generated model structure and dimension-specific transition information.
6. If an MDPNML model is generated, use the compatible [MDPySPN](https://github.com/atikh/MDPySPN) implementation for simulation.

## Expected Results

Depending on the provided implementation, the workflow produces the extracted process structure and related features, including the following:

- Lists of places, transitions, and arcs forming the SPN skeleton.
- Extracted resource and control-flow relations.
- The MTT with time and non-temporal dimension impacts.
- An MDSPN representation suitable for subsequent modeling and simulation.
- An MDPNML model when the MDPNML export step is included.

Users should review the extracted process flow and resource behavior before using the resulting model for operational analysis or decision support.

## Related Software

[**MDPySPN**](https://github.com/atikh/MDPySPN) is a Python-based tool for modeling and simulating Multidimensional Stochastic Petri Nets. Model extraction and model execution are separate stages; MDPySPN is used for simulation of the resulting models.

## Citation

If you use the automated CDT extraction methodology or the accompanying example MELs, please cite:
```bibtex
@article{X,
  author  = {Khodadadi, Atieh, Mahmood, Meryem, and Lazarova-Molnar, Sanja},
  title   = {Xs},
  journal = {X},
  volume  = {X},
  pages   = {X},
  year    = {202X},
  doi     = {X}
}

```bibtex
@article{Khodadadi2026AutomatedCDT,
  author  = {Khodadadi, Atieh and Lazarova-Molnar, Sanja},
  title   = {Automated extraction of comprehensive digital twin models for smart manufacturing systems},
  journal = {Journal of Manufacturing Systems},
  volume  = {85},
  pages   = {287--306},
  year    = {2026},
  doi     = {10.1016/j.jmsy.2026.01.012}
}
```

## Acknowledgment

This research was supported by the **ONE4ALL** project, funded by the European Union under Horizon Europe Grant Agreement No. **101091877**.

		## Funding and disclaimer
		
		 <img width="250" alt="Funded by the European Union" src="https://github.com/user-attachments/assets/250ad04b-0699-43fe-9a10-58851667edef" />
		
		**Disclaimer**
		
		Funded by the European Union. Views and opinions expressed are however those of the author(s) only and do not necessarily reflect those of the European Union or HADEA. Neither the European Union nor the granting authority can be held responsible for them.
		
		© Copyright in this document remains vested with the ONE4ALL Partners, 2023-2026
		
		This deliverable contains original unpublished work except where clearly indicated otherwise. Acknowledgement of previously published material and of the work of others has been made through appropriate citation, quotation or both. Reproduction is authorised provided the source is acknowledged.
		
ONE4ALL project is funded by the European Union under the Grant Agreement No 101091877. Views and opinions expressed are however those of the author(s) only and do not necessarily reflect those of the European Union or HADEA. Neither the European Union nor the granting authority can be held responsible for them.
